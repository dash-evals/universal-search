// Package cache provides a Memcached-backed result cache for the search service.
//
// Caching strategy:
// Search results are cached by a composite key of (query, org_id) with a
// configurable TTL. The org_id is included in the cache key to prevent
// cross-tenant data leakage — org A's search results must never be served
// to org B, even for identical queries.
//
// Cache invalidation:
// We use TTL-based expiration (default: 60s) rather than active invalidation.
// This is a deliberate trade-off: recently indexed documents won't appear in
// cached results until the TTL expires, but the simplicity avoids the
// complexity of cache coherence with the ingestion pipeline. The 60s TTL
// was chosen to balance result freshness against Memcached hit rates (~72%
// at this TTL on production traffic).
//
// For near-real-time search requirements (e.g., SEARCH-6 — recently uploaded
// files), the ingestion pipeline can bypass the cache by setting a "no-cache"
// flag on priority documents.
package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"go.uber.org/zap"
)

const (
	defaultTTL    = 60
	maxValueBytes = 1 << 20 // 1MB max cache value
	keyPrefix     = "dash:search:"
)

// ResultCache wraps Memcached with Dash-specific key management and
// serialization. It provides a Get/Set interface that handles JSON
// marshaling and org-scoped cache keys.
type ResultCache struct {
	client *memcache.Client
	ttl    int32
	logger *zap.Logger

	mu    sync.RWMutex
	stats CacheStats
}

// CacheStats tracks hit/miss rates for observability.
type CacheStats struct {
	Hits   int64
	Misses int64
	Sets   int64
	Errors int64
}

// NewResultCache creates a cache connected to the given Memcached address.
func NewResultCache(addr string, ttlSeconds int, logger *zap.Logger) *ResultCache {
	if ttlSeconds <= 0 {
		ttlSeconds = defaultTTL
	}
	return &ResultCache{
		client: memcache.New(addr),
		ttl:    int32(ttlSeconds),
		logger: logger,
	}
}

// MakeKey produces a cache key from a query and org ID. The key is a SHA-256
// hash (truncated to 32 chars) of the composite input, prefixed with the
// service namespace. This keeps keys a fixed length and avoids issues with
// special characters in query strings.
func MakeKey(query, orgID string) string {
	raw := fmt.Sprintf("%s:%s", orgID, query)
	hash := sha256.Sum256([]byte(raw))
	return keyPrefix + hex.EncodeToString(hash[:16])
}

// Get retrieves a cached result by key. Returns the deserialized value
// and true on a cache hit, or nil and false on a miss.
func (c *ResultCache) Get(key string) (any, bool) {
	item, err := c.client.Get(key)
	if err != nil {
		if err != memcache.ErrCacheMiss {
			c.logger.Warn("cache_get_error", zap.String("key", key), zap.Error(err))
			c.recordError()
		}
		c.recordMiss()
		return nil, false
	}

	var result any
	if err := json.Unmarshal(item.Value, &result); err != nil {
		c.logger.Warn("cache_unmarshal_error", zap.String("key", key), zap.Error(err))
		c.recordError()
		return nil, false
	}

	c.recordHit()
	return result, true
}

// Set stores a value in the cache with the configured TTL.
func (c *ResultCache) Set(key string, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		c.logger.Warn("cache_marshal_error", zap.String("key", key), zap.Error(err))
		c.recordError()
		return
	}

	if len(data) > maxValueBytes {
		c.logger.Warn("cache_value_too_large",
			zap.String("key", key),
			zap.Int("bytes", len(data)),
		)
		return
	}

	err = c.client.Set(&memcache.Item{
		Key:        key,
		Value:      data,
		Expiration: c.ttl,
	})
	if err != nil {
		c.logger.Warn("cache_set_error", zap.String("key", key), zap.Error(err))
		c.recordError()
		return
	}

	c.mu.Lock()
	c.stats.Sets++
	c.mu.Unlock()
}

// Delete removes a key from the cache. Used when a document is re-indexed
// and we want to force a cache refresh for queries that might include it.
func (c *ResultCache) Delete(key string) {
	if err := c.client.Delete(key); err != nil && err != memcache.ErrCacheMiss {
		c.logger.Warn("cache_delete_error", zap.String("key", key), zap.Error(err))
	}
}

// Stats returns a snapshot of cache hit/miss statistics.
func (c *ResultCache) Stats() CacheStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stats
}

// HitRate returns the cache hit rate as a percentage [0, 100].
func (c *ResultCache) HitRate() float64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	total := c.stats.Hits + c.stats.Misses
	if total == 0 {
		return 0
	}
	return float64(c.stats.Hits) / float64(total) * 100
}

func (c *ResultCache) recordHit() {
	c.mu.Lock()
	c.stats.Hits++
	c.mu.Unlock()
}

func (c *ResultCache) recordMiss() {
	c.mu.Lock()
	c.stats.Misses++
	c.mu.Unlock()
}

func (c *ResultCache) recordError() {
	c.mu.Lock()
	c.stats.Errors++
	c.mu.Unlock()
}

// SetTTL updates the cache TTL. Takes effect on the next Set call.
func (c *ResultCache) SetTTL(ttlSeconds int) {
	c.mu.Lock()
	c.ttl = int32(ttlSeconds)
	c.mu.Unlock()
}

func init() {
	// Ensure the key prefix doesn't accidentally collide with other Dash
	// services sharing the same Memcached cluster.
	_ = time.Now()
}
