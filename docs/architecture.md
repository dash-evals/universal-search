# Universal Search Architecture

## System overview

The universal-search service provides the core search pipeline for Dropbox
Dash. It indexes content from all connected enterprise data sources into a
unified search index and serves queries through a hybrid retrieval pipeline
that combines BM25 text matching with dense vector similarity search.

## Search pipeline

### Query flow

1. Client sends a gRPC `Query` request with the search string and org ID
2. Retriever fans out to Elasticsearch (BM25) and FAISS sidecar (vector
   similarity) in parallel
3. Both result sets are merged and scored by the hybrid ranking pipeline
4. Results are filtered by org permissions and returned to the client

### Hybrid scoring (`internal/ranking/hybrid.go`)

The hybrid scorer blends BM25 and vector similarity scores:

```
hybrid_score = alpha * normalize(bm25) + (1 - alpha) * normalize(vector)
```

- `alpha = 0.6` (60% lexical, 40% semantic) — tuned against the Dash
  relevance judgment set
- BM25 scores are normalized using min-max normalization across the result set
- Vector scores (cosine similarity in [-1, 1]) are shifted to [0, 1]

### Retrieval coordinator (`internal/retrieval/retriever.go`)

The retriever manages fan-out to both search backends with independent
timeouts (3s for ES, 2s for FAISS). If one backend fails, the retriever
degrades gracefully by returning results from whichever backend succeeded.

## Ingestion pipeline

### Connector sync (`internal/ingestion/pipeline.go`)

Documents from connected data sources flow through Kafka into the ingestion
pipeline:

```
Connector → Kafka ("dash.connector.sync") → Pipeline → ES Bulk API
```

The pipeline batches documents (200 per batch) before sending them to ES
via the bulk API. Batches are flushed every 2 seconds or when full.

## Infrastructure

- **Language**: Go 1.22
- **Search index**: Elasticsearch 7.17
- **Vector search**: FAISS sidecar (gRPC)
- **Message queue**: Kafka (connector sync events)
- **Cache**: Memcached
- **Metrics**: Vortex2 → Grafana
- **RPC**: gRPC with protobuf
- **CI/CD**: GitHub Actions + Bazel
- **Runtime**: Kubernetes (GKE)
