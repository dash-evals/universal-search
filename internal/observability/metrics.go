// Package observability provides Vortex2 metrics instrumentation for the
// universal-search service.
//
// Vortex2 is Dropbox's internal metrics pipeline (similar to Prometheus +
// Grafana). We emit counters, histograms, and gauges for search latency,
// throughput, cache hit rates, and ingestion lag.
package observability

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"
)

// MetricType distinguishes counter, histogram, and gauge metrics.
type MetricType int

const (
	Counter MetricType = iota
	Histogram
	Gauge
)

// Metric is a single metric data point emitted to Vortex2.
type Metric struct {
	Name      string
	Type      MetricType
	Value     float64
	Tags      map[string]string
	Timestamp time.Time
}

// Vortex2Sink abstracts the Vortex2 metrics backend for testing.
type Vortex2Sink interface {
	Emit(ctx context.Context, metrics []Metric) error
}

// MetricsCollector aggregates metrics and flushes them to Vortex2 at
// regular intervals.
type MetricsCollector struct {
	vortex Vortex2Sink
	logger *zap.Logger

	mu             sync.Mutex
	pendingMetrics []Metric
}

// NewMetricsCollector creates a new collector with the given sink.
func NewMetricsCollector(vortex Vortex2Sink, logger *zap.Logger) *MetricsCollector {
	return &MetricsCollector{
		vortex:         vortex,
		logger:         logger,
		pendingMetrics: make([]Metric, 0, 256),
	}
}

// RecordSearchLatency emits a histogram metric for search query latency.
func (mc *MetricsCollector) RecordSearchLatency(latencyMs float64, backend string, cacheHit bool) {
	tags := map[string]string{
		"backend":   backend,
		"cache_hit": boolToStr(cacheHit),
	}
	mc.record(Metric{
		Name:      "search.query.latency_ms",
		Type:      Histogram,
		Value:     latencyMs,
		Tags:      tags,
		Timestamp: time.Now(),
	})
}

// RecordIngestionLag emits a gauge for current ingestion pipeline lag.
func (mc *MetricsCollector) RecordIngestionLag(lagMs float64, connectorID string) {
	mc.record(Metric{
		Name:      "search.ingestion.lag_ms",
		Type:      Gauge,
		Value:     lagMs,
		Tags:      map[string]string{"connector_id": connectorID},
		Timestamp: time.Now(),
	})
}

// RecordCacheHitRate emits the current cache hit rate as a gauge.
func (mc *MetricsCollector) RecordCacheHitRate(hitRate float64) {
	mc.record(Metric{
		Name:      "search.cache.hit_rate",
		Type:      Gauge,
		Value:     hitRate,
		Tags:      map[string]string{},
		Timestamp: time.Now(),
	})
}

// Flush sends all pending metrics to Vortex2.
func (mc *MetricsCollector) Flush(ctx context.Context) error {
	mc.mu.Lock()
	metrics := mc.pendingMetrics
	mc.pendingMetrics = make([]Metric, 0, 256)
	mc.mu.Unlock()

	if len(metrics) == 0 {
		return nil
	}

	if err := mc.vortex.Emit(ctx, metrics); err != nil {
		mc.logger.Error("vortex_flush_error", zap.Error(err), zap.Int("count", len(metrics)))
		return err
	}
	mc.logger.Debug("metrics_flushed", zap.Int("count", len(metrics)))
	return nil
}

// RunFlushLoop starts a background goroutine that flushes metrics at
// regular intervals. Returns when the context is done.
func (mc *MetricsCollector) RunFlushLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			mc.Flush(context.Background())
			return
		case <-ticker.C:
			mc.Flush(ctx)
		}
	}
}

func (mc *MetricsCollector) record(m Metric) {
	mc.mu.Lock()
	mc.pendingMetrics = append(mc.pendingMetrics, m)
	mc.mu.Unlock()
}

func boolToStr(b bool) string {
	if b {
		return "true"
	}
	return "false"
}
