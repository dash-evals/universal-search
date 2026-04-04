# Universal Search Architecture

## System overview

The universal-search service provides the core search pipeline for Dropbox
Dash. It indexes content from all connected enterprise data sources into a
unified search index and serves queries through a hybrid retrieval pipeline
that combines BM25 text matching with dense vector similarity search.

## Search pipeline

### Query flow

1. Client sends a gRPC `Query` request with the search string and org ID
2. Retriever checks the Memcached result cache
3. On cache miss, retriever fans out to Elasticsearch (BM25) and FAISS
   sidecar (vector similarity) in parallel
4. Both result sets are merged and scored by the hybrid ranking pipeline
5. Results are filtered by org permissions and returned to the client
6. Merged results are cached for future identical queries

### Hybrid scoring (`internal/ranking/hybrid.go`)

The hybrid scorer blends BM25 and vector similarity scores:

```
hybrid_score = alpha * normalize(bm25) + (1 - alpha) * normalize(vector)
```

- `alpha = 0.6` (60% lexical, 40% semantic) — tuned against the Dash
  relevance judgment set
- BM25 scores are normalized using min-max normalization across the result set
- Vector scores (cosine similarity in [-1, 1]) are shifted to [0, 1]
- NaN protection: when all BM25 scores are identical (min == max), normalized
  scores default to 0.5 instead of NaN (SEARCH-1 fix)

### Retrieval coordinator (`internal/retrieval/retriever.go`)

The retriever manages fan-out to both search backends with independent
timeouts (3s for ES, 2s for FAISS). If one backend fails, the retriever
degrades gracefully by returning results from whichever backend succeeded.

### Result caching (`internal/cache/memcached.go`)

Memcached caches search results by a composite key of `SHA256(org_id:query)`.
Cache TTL is 60s. The org_id in the key prevents cross-tenant data leakage.

Cache hit rate in production: ~72%.

## Ingestion pipeline

### Connector sync (`internal/ingestion/pipeline.go`)

Documents from connected data sources flow through Kafka into the ingestion
pipeline:

```
Connector → Kafka ("dash.connector.sync") → Pipeline → ES Bulk API
```

The pipeline batches documents before sending them to ES via the bulk API.
Batch size adapts based on current index lag:

| Condition | Batch size | Flush interval |
|---|---|---|
| Normal (lag < 15s) | 200 | 2s |
| Backpressure (lag 15-30s) | 200-1000 (linear) | 1s |
| Circuit breaker (lag > 30s) | 1000 | 500ms |

This adaptive sizing was added for SEARCH-3. Bulk connector syncs (e.g., a
new customer connecting a large Google Drive) previously overwhelmed the
indexer and pushed lag above the 30s SLA for all orgs.

## Observability (`internal/observability/metrics.go`)

Metrics are emitted to Vortex2 (Dropbox's internal metrics pipeline):

- `search.query.latency_ms` — histogram of search query latency
- `search.ingestion.lag_ms` — gauge of current ingestion lag
- `search.cache.hit_rate` — gauge of Memcached hit rate

Search analytics events are tracked for the relevance dashboard (SEARCH-4):
each query records the search string, result count, top result, latency, and
backend used. These events feed the Grafana dashboard used by the ranking
team to evaluate scoring changes.

## Infrastructure

- **Language**: Go 1.22
- **Search index**: Elasticsearch 7.17 (migration to 8.x planned, SEARCH-5)
- **Vector search**: FAISS sidecar (gRPC)
- **Message queue**: Kafka (connector sync events)
- **Cache**: Memcached
- **Metrics**: Vortex2 → Grafana
- **RPC**: gRPC with protobuf
- **CI/CD**: GitHub Actions + Bazel
- **Runtime**: Kubernetes (GKE)
