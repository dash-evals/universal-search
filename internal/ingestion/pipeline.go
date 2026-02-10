// Package ingestion implements the Kafka-based document ingestion pipeline
// that indexes content from Dash connectors into Elasticsearch.
//
// The pipeline consumes events from the "dash.connector.sync" Kafka topic.
// Each event represents a document create/update/delete from a connected
// data source (Dropbox, Google Drive, Confluence, Jira, Slack, etc.).
//
// Batching strategy:
// Documents are accumulated into fixed-size batches (200 docs) before being
// sent to ES via the bulk API. Batches are flushed every 2 seconds or when
// the batch is full, whichever comes first.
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

const (
	defaultBatchSize     = 200
	defaultFlushInterval = 2 * time.Second
)

// Pipeline consumes connector events from Kafka and indexes them into ES.
type Pipeline struct {
	consumer  KafkaConsumer
	esClient  *index.Client
	logger    *zap.Logger

	mu    sync.Mutex
	batch []index.Document

	stats PipelineStats
}

// PipelineStats tracks ingestion throughput and health metrics.
type PipelineStats struct {
	DocsIndexed    int64
	BatchesFlushed int64
	Errors         int64
	CurrentLagMs   float64
}

// NewPipeline creates a new ingestion pipeline.
func NewPipeline(consumer KafkaConsumer, esClient *index.Client, logger *zap.Logger) *Pipeline {
	return &Pipeline{
		consumer: consumer,
		esClient: esClient,
		logger:   logger,
		batch:    make([]index.Document, 0, defaultBatchSize),
	}
}

// Run starts the ingestion loop. It blocks until the context is cancelled.
func (p *Pipeline) Run(ctx context.Context) error {
	ticker := time.NewTicker(defaultFlushInterval)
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
			shouldFlush := len(p.batch) >= defaultBatchSize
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
	p.batch = make([]index.Document, 0, defaultBatchSize)
	p.mu.Unlock()

	start := time.Now()
	err := p.esClient.BulkIndex(ctx, toIndex, false)
	elapsed := time.Since(start)

	if err != nil {
		p.mu.Lock()
		p.batch = append(toIndex, p.batch...)
		p.mu.Unlock()
		return err
	}

	p.mu.Lock()
	p.stats.DocsIndexed += int64(len(toIndex))
	p.stats.BatchesFlushed++
	p.stats.CurrentLagMs = elapsed.Seconds() * 1000
	p.mu.Unlock()

	p.logger.Info("batch_indexed",
		zap.Int("docs", len(toIndex)),
		zap.Duration("elapsed", elapsed),
	)

	return p.consumer.CommitOffset(ctx)
}

// Stats returns a snapshot of the pipeline's current metrics.
func (p *Pipeline) Stats() PipelineStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}
