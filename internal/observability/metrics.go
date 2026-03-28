// Package observability provides Vortex2 metrics instrumentation and search
// analytics event tracking for the universal-search service.
//
// Vortex2 is Dropbox's internal metrics pipeline (similar to Prometheus +
// Grafana). We emit counters, histograms, and gauges for search latency,
// throughput, cache hit rates, and ingestion lag.
//
// Search analytics (SEARCH-4):
// In addition to operational metrics, we track per-query analytics events
// that feed the search relevance dashboard. These events record what the
// user searched for, which results were returned, and (when available)
// which result the user clicked. This data is used by the ranking team
// to evaluate scoring changes and tune the hybrid alpha parameter.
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

// SearchAnalyticsEvent records a search query and its results for the
// relevance dashboard. These events are batched and flushed to the
// analytics pipeline every 10 seconds.
type SearchAnalyticsEvent struct {
	QueryID     string            `json:"query_id"`
	Query       string            `json:"query"`
	OrgID       string            `json:"org_id"`
	ResultCount int               `json:"result_count"`
	TopResultID string            `json:"top_result_id"`
	TopScore    float64           `json:"top_score"`
	LatencyMs   float64           `json:"latency_ms"`
	CacheHit    bool              `json:"cache_hit"`
	Backend     string            `json:"backend"` // "hybrid", "bm25_only", "vector_only"
	Timestamp   time.Time         `json:"timestamp"`
	Tags        map[string]string `json:"tags,omitempty"`
}

// Vortex2Sink abstracts the Vortex2 metrics backend for testing.
type Vortex2Sink interface {
	Emit(ctx context.Context, metrics []Metric) error
}

// AnalyticsSink abstracts the analytics event pipeline.
type AnalyticsSink interface {
	Send(ctx context.Context, events []SearchAnalyticsEvent) error
}

// MetricsCollector aggregates metrics and analytics events, flushing them
// to Vortex2 and the analytics pipeline at regular intervals.
type MetricsCollector struct {
	vortex    Vortex2Sink
	analytics AnalyticsSink
	logger    *zap.Logger

	mu             sync.Mutex
	pendingMetrics []Metric
	pendingEvents  []SearchAnalyticsEvent
}

// NewMetricsCollector creates a new collector with the given sinks.
func NewMetricsCollector(vortex Vortex2Sink, analytics AnalyticsSink, logger *zap.Logger) *MetricsCollector {
	return &MetricsCollector{
		vortex:         vortex,
		analytics:      analytics,
		logger:         logger,
		pendingMetrics: make([]Metric, 0, 256),
		pendingEvents:  make([]SearchAnalyticsEvent, 0, 64),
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

// RecordSearchEvent tracks a search analytics event for the relevance dashboard.
func (mc *MetricsCollector) RecordSearchEvent(event SearchAnalyticsEvent) {
	event.Timestamp = time.Now()
	mc.mu.Lock()
	mc.pendingEvents = append(mc.pendingEvents, event)
	mc.mu.Unlock()
}

// Flush sends all pending metrics and analytics events to their sinks.
func (mc *MetricsCollector) Flush(ctx context.Context) error {
	mc.mu.Lock()
	metrics := mc.pendingMetrics
	events := mc.pendingEvents
	mc.pendingMetrics = make([]Metric, 0, 256)
	mc.pendingEvents = make([]SearchAnalyticsEvent, 0, 64)
	mc.mu.Unlock()

	if len(metrics) > 0 {
		if err := mc.vortex.Emit(ctx, metrics); err != nil {
			mc.logger.Error("vortex_flush_error", zap.Error(err), zap.Int("count", len(metrics)))
			return err
		}
		mc.logger.Debug("metrics_flushed", zap.Int("count", len(metrics)))
	}

	if len(events) > 0 {
		if err := mc.analytics.Send(ctx, events); err != nil {
			mc.logger.Error("analytics_flush_error", zap.Error(err), zap.Int("count", len(events)))
			return err
		}
		mc.logger.Debug("analytics_flushed", zap.Int("count", len(events)))
	}
	return nil
}

// RunFlushLoop starts a background goroutine that flushes metrics and
// analytics events at regular intervals. Returns when the context is done.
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
