# universal-search

Core search pipeline for [Dropbox Dash](https://dash.dropbox.com) — indexing, retrieval,
and relevance ranking across all connected enterprise content.

## Overview

`universal-search` powers Dash's unified search experience. It indexes content from
Dropbox, Google Workspace, Confluence, Jira, Slack, and other connectors into a single
search index, then serves queries through a hybrid retrieval pipeline that combines
traditional BM25 text matching with vector similarity search.

### Key capabilities

- **Hybrid retrieval** — combines Elasticsearch BM25 scores with dense vector similarity
  from a FAISS sidecar. Results are merged using a weighted scoring pipeline with
  configurable alpha blending between lexical and semantic signals.
- **Ingestion pipeline** — Kafka-based connector sync that indexes documents from all
  connected data sources. Supports adaptive batch sizing to handle backpressure during
  bulk syncs without exceeding the index lag SLA.
- **Result caching** — Memcached layer that caches search results for identical queries
  within a configurable TTL window. Cache keys include the user's org and permission
  scope to prevent cross-tenant data leakage.
- **gRPC API** — serves search queries to the Dash agent and Dash web/mobile clients
  over gRPC with protobuf serialization. Supports streaming results for typeahead.

## Architecture

```
┌──────────────┐     ┌────────────────┐     ┌──────────────────┐
│  Dash Agent / │────▶│  gRPC Server   │────▶│  Retriever       │
│  Web Client   │     │  (searchd)     │     │  (fan-out)       │
└──────────────┘     └────────────────┘     └────────┬─────────┘
                                                      │
                              ┌────────────────────────┼──────────────┐
                              ▼                        ▼              ▼
                     ┌────────────────┐    ┌──────────────────┐  ┌────────┐
                     │  Elasticsearch │    │  FAISS Sidecar   │  │ Cache  │
                     │  (BM25)        │    │  (Vector)        │  │ (MC)   │
                     └────────────────┘    └──────────────────┘  └────────┘
                              ▲
                     ┌────────────────┐
                     │  Ingestion     │◀── Kafka (connector events)
                     │  Pipeline      │
                     └────────────────┘
```

See [docs/architecture.md](docs/architecture.md) for the full design document.

## Quick start

```bash
git clone https://github.com/dash-evals/universal-search.git
cd universal-search
go build -o bin/searchd ./cmd/searchd/

# Run tests
go test -race ./...

# Start the server (requires ES and Memcached)
ELASTICSEARCH_URL=http://localhost:9200 \
MEMCACHED_ADDR=localhost:11211 \
./bin/searchd --port=50051
```

### Environment variables

| Variable | Description | Default |
|---|---|---|
| `ELASTICSEARCH_URL` | Elasticsearch cluster URL | `http://localhost:9200` |
| `KAFKA_BROKERS` | Kafka broker addresses (comma-separated) | `localhost:9092` |
| `MEMCACHED_ADDR` | Memcached server address | `localhost:11211` |
| `FAISS_SIDECAR_ADDR` | FAISS vector search sidecar gRPC address | `localhost:50052` |
| `GRPC_PORT` | gRPC server listen port | `50051` |
| `VORTEX2_ENDPOINT` | Vortex2 metrics collector endpoint | `localhost:4317` |

## Project structure

```
cmd/searchd/           # gRPC server entrypoint
internal/
├── ranking/           # Hybrid BM25 + vector scoring pipeline
│   └── hybrid.go      # Score normalization, alpha blending, NaN handling
├── retrieval/         # Search coordinator with fan-out to backends
│   └── retriever.go   # Parallel ES + vector queries, result merging
├── ingestion/         # Kafka consumer and document indexing
│   └── pipeline.go    # Batch sizing, backpressure, connector sync
├── index/             # Elasticsearch client and index management
│   └── elastic.go     # CRUD, bulk indexing, mapping lifecycle
├── cache/             # Memcached result caching
│   └── memcached.go   # TTL eviction, org-scoped cache keys
└── observability/     # Metrics and analytics
    └── metrics.go     # Vortex2 instrumentation, search analytics events
proto/search/          # gRPC service definitions
docs/                  # Architecture and design docs
```

## Current work (Q2 2026)

- **Hybrid scoring stability** — fixed NaN normalization bug (SEARCH-1); now working on
  query intent classification to route queries to the optimal retrieval strategy (SEARCH-2).
- **Ingestion throughput** — adaptive batch sizing reduced p99 index lag from 45s to ~25s
  (SEARCH-3). Still above the 30s SLA during peak connector syncs.
- **Search analytics** — event tracking is wired; building the Grafana dashboard for
  relevance metrics (SEARCH-4).
- **ES 8.x migration** — planned for late Q2 (SEARCH-5).

## Contributors

- **Alex Petrov** — retrieval and ranking
- **Liam O'Connell** — ingestion pipeline
- **Nina Kowalski** — product requirements
- **Priya Desai** — observability
