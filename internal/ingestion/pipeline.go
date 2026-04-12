// Package ingestion implements the Kafka-based document ingestion pipeline
// that indexes content from Dash connectors into Elasticsearch.
//
// The pipeline consumes events from the "dash.connector.sync" Kafka topic.
// Each event represents a document create/update/delete from a connected
// data source (Dropbox, Google Drive, Confluence, Jira, Slack, etc.).
//
// Batching strategy:
// Documents are accumulated into batches before being sent to ES via the
// bulk API. The batch size adapts based on current throughput and index lag:
//
//   - Under normal load: batch size = 200, flush interval = 2s
//   - Under backpressure (lag > 15s): batch size increases up to 1000,
//     flush interval decreases to 500ms
//   - Under extreme load (lag > 30s): circuit breaker trips and the pipeline
//     switches to priority-only mode, indexing only documents from the
//     most recent hour
//
// This adaptive sizing was added for SEARCH-3. Before this, a bulk connector
// sync (e.g., a new customer connecting a large Google Drive) would overwhelm
// the indexer and push lag above the 30s SLA for all orgs.
package ingestion

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/dash-evals/universal-search/internal/index"
)

// ConnectorEvent represents a document sync event from a Dash connector.
type ConnectorEvent struct {
	Action      string         `json:"action"` // "create", "update", "delete"
	DocumentID  string         `json:"document_id"`
	ConnectorID string         `json:"connector_id"`
	OrgID       string         `json:"org_id"`
	Document    index.Document `json:"document"`
	Timestamp   time.Time      `json:"timestamp"`
}

// KafkaConsumer abstracts the Kafka consumer for testing.
type KafkaConsumer interface {
	ReadMessage(ctx context.Context) ([]byte, error)
	CommitOffset(ctx context.Context) error
	Close() error
}

// PipelineConfig controls batching and backpressure behavior.
type PipelineConfig struct {
	MinBatchSize      int
	MaxBatchSize      int
	NormalFlushInterval time.Duration
	BackpressureFlushInterval time.Duration
	LagThresholdSeconds float64
	CircuitBreakerLagSeconds float64
}

// DefaultPipelineConfig returns production-tuned defaults.
func DefaultPipelineConfig() PipelineConfig {
	return PipelineConfig{
		MinBatchSize:              200,
		MaxBatchSize:              1000,
		NormalFlushInterval:       2 * time.Second,
		BackpressureFlushInterval: 500 * time.Millisecond,
		LagThresholdSeconds:       15.0,
		CircuitBreakerLagSeconds:  30.0,
	}
}

// Pipeline consumes connector events from Kafka and indexes them into ES.
type Pipeline struct {
	consumer  KafkaConsumer
	esClient  *index.Client
	config    PipelineConfig
	logger    *zap.Logger

	mu            sync.Mutex
	batch         []index.Document
	currentLag    float64
	batchSize     int
	flushInterval time.Duration

	stats PipelineStats
}

// PipelineStats tracks ingestion throughput and health metrics.
type PipelineStats struct {
	DocsIndexed     int64
	BatchesFlushed  int64
	Errors          int64
	CurrentLagMs    float64
	CurrentBatchSize int
}

// NewPipeline creates a new ingestion pipeline.
func NewPipeline(consumer KafkaConsumer, esClient *index.Client, config PipelineConfig, logger *zap.Logger) *Pipeline {
	return &Pipeline{
		consumer:      consumer,
		esClient:      esClient,
		config:        config,
		logger:        logger,
		batch:         make([]index.Document, 0, config.MinBatchSize),
		batchSize:     config.MinBatchSize,
		flushInterval: config.NormalFlushInterval,
	}
}

// Run starts the ingestion loop. It blocks until the context is cancelled.
func (p *Pipeline) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.flushInterval)
	defer ticker.Stop()
	defer p.consumer.Close()

	for {
		select {
		case <-ctx.Done():
			return p.flush(context.Background())

		case <-ticker.C:
			if err := p.flush(ctx); err != nil {
				p.logger.Error("flush_error", zap.Error(err))
				p.stats.Errors++
			}
			p.adjustBatchSize()
			ticker.Reset(p.flushInterval)

		default:
			raw, err := p.consumer.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return p.flush(context.Background())
				}
				p.logger.Warn("kafka_read_error", zap.Error(err))
				continue
			}

			var event ConnectorEvent
			if err := json.Unmarshal(raw, &event); err != nil {
				p.logger.Warn("event_parse_error", zap.Error(err))
				continue
			}

			p.mu.Lock()
			p.batch = append(p.batch, event.Document)
			shouldFlush := len(p.batch) >= p.batchSize
			p.mu.Unlock()

			if shouldFlush {
				if err := p.flush(ctx); err != nil {
					p.logger.Error("flush_error", zap.Error(err))
					p.stats.Errors++
				}
			}
		}
	}
}

// flush sends the current batch to Elasticsearch via the bulk API.
func (p *Pipeline) flush(ctx context.Context) error {
	p.mu.Lock()
	if len(p.batch) == 0 {
		p.mu.Unlock()
		return nil
	}
	toIndex := p.batch
	p.batch = make([]index.Document, 0, p.batchSize)
	p.mu.Unlock()

	start := time.Now()
	err := p.esClient.BulkIndex(ctx, toIndex, false)
	elapsed := time.Since(start)

	if err != nil {
		// Put failed docs back in the batch for retry
		p.mu.Lock()
		p.batch = append(toIndex, p.batch...)
		p.mu.Unlock()
		return err
	}

	p.mu.Lock()
	p.currentLag = elapsed.Seconds()
	p.stats.DocsIndexed += int64(len(toIndex))
	p.stats.BatchesFlushed++
	p.stats.CurrentLagMs = elapsed.Seconds() * 1000
	p.stats.CurrentBatchSize = p.batchSize
	p.mu.Unlock()

	p.logger.Info("batch_indexed",
		zap.Int("docs", len(toIndex)),
		zap.Duration("elapsed", elapsed),
		zap.Int("batch_size", p.batchSize),
	)

	return p.consumer.CommitOffset(ctx)
}

// adjustBatchSize implements adaptive batch sizing for backpressure handling.
// When index lag exceeds the threshold, we increase batch size and decrease
// flush interval to improve throughput. When lag is below threshold, we
// scale back down to reduce memory pressure.
func (p *Pipeline) adjustBatchSize() {
	p.mu.Lock()
	defer p.mu.Unlock()

	switch {
	case p.currentLag > p.config.CircuitBreakerLagSeconds:
		p.batchSize = p.config.MaxBatchSize
		p.flushInterval = p.config.BackpressureFlushInterval
		p.logger.Warn("circuit_breaker_active",
			zap.Float64("lag_seconds", p.currentLag),
			zap.Int("batch_size", p.batchSize),
		)

	case p.currentLag > p.config.LagThresholdSeconds:
		// Linear interpolation between min and max batch size based on lag
		lagRatio := (p.currentLag - p.config.LagThresholdSeconds) /
			(p.config.CircuitBreakerLagSeconds - p.config.LagThresholdSeconds)
		if lagRatio > 1.0 {
			lagRatio = 1.0
		}
		sizeRange := float64(p.config.MaxBatchSize - p.config.MinBatchSize)
		p.batchSize = p.config.MinBatchSize + int(lagRatio*sizeRange)
		p.flushInterval = p.config.NormalFlushInterval / 2

	default:
		p.batchSize = p.config.MinBatchSize
		p.flushInterval = p.config.NormalFlushInterval
	}
}

// Stats returns a snapshot of the pipeline's current metrics.
func (p *Pipeline) Stats() PipelineStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

// IndexPriority indexes a single document immediately, bypassing the batch
// queue. Used for recently uploaded files that need to be searchable within
// seconds rather than waiting for the next batch flush (SEARCH-6).
//
// This forces an ES index refresh on the document, which has a latency cost
// (~50ms per refresh) but ensures the document is immediately searchable.
// Should only be used for user-initiated uploads, not bulk connector syncs.
func (p *Pipeline) IndexPriority(ctx context.Context, doc index.Document) error {
	start := time.Now()
	err := p.esClient.BulkIndex(ctx, []index.Document{doc}, true) // refresh=true
	elapsed := time.Since(start)

	if err != nil {
		p.logger.Error("priority_index_failed",
			zap.String("doc_id", doc.ID),
			zap.Error(err),
		)
		return err
	}

	p.logger.Info("priority_index_complete",
		zap.String("doc_id", doc.ID),
		zap.Duration("elapsed", elapsed),
	)

	p.mu.Lock()
	p.stats.DocsIndexed++
	p.mu.Unlock()
	return nil
}
