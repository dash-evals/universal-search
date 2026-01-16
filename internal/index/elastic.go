// Package index provides the Elasticsearch client wrapper and index lifecycle
// management for the Dash search service.
//
// This package abstracts Elasticsearch operations behind a clean interface so
// the retrieval and ingestion layers don't depend on the ES client library
// directly. When we migrate to ES 8.x (SEARCH-5), only this package needs
// to change.
//
// Index strategy:
// We use time-based index aliases (e.g., "dash-content-2026.04") with a
// rollover policy. Each connector sync writes to the current write alias,
// and search queries hit the read alias that spans all active indices.
// This gives us zero-downtime reindexing and easy retention management.
package index

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v7"
	"github.com/elastic/go-elasticsearch/v7/esapi"
	"go.uber.org/zap"
)

// Document represents a single searchable item in the index.
type Document struct {
	ID          string            `json:"id"`
	Title       string            `json:"title"`
	Content     string            `json:"content"`
	Source      string            `json:"source"`
	ConnectorID string            `json:"connector_id"`
	OrgID       string            `json:"org_id"`
	AuthorEmail string            `json:"author_email"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
	Embedding   []float32         `json:"embedding,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// SearchHit is a single result from an Elasticsearch query.
type SearchHit struct {
	ID     string   `json:"id"`
	Score  float64  `json:"score"`
	Source Document `json:"source"`
}

// Client wraps the Elasticsearch client with Dash-specific index operations.
type Client struct {
	es         *elasticsearch.Client
	readAlias  string
	writeAlias string
	logger     *zap.Logger
}

// NewClient creates a new Elasticsearch client connected to the given URL.
func NewClient(esURL string, logger *zap.Logger) (*Client, error) {
	cfg := elasticsearch.Config{
		Addresses: []string{esURL},
	}
	es, err := elasticsearch.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("creating ES client: %w", err)
	}
	return &Client{
		es:         es,
		readAlias:  "dash-content-read",
		writeAlias: "dash-content-write",
		logger:     logger,
	}, nil
}

// Search executes a search query against the read alias and returns matching hits.
func (c *Client) Search(ctx context.Context, query map[string]any, size int) ([]SearchHit, error) {
	body, err := json.Marshal(map[string]any{
		"query": query,
		"size":  size,
	})
	if err != nil {
		return nil, fmt.Errorf("marshaling query: %w", err)
	}

	resp, err := c.es.Search(
		c.es.Search.WithContext(ctx),
		c.es.Search.WithIndex(c.readAlias),
		c.es.Search.WithBody(bytes.NewReader(body)),
	)
	if err != nil {
		return nil, fmt.Errorf("executing search: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("ES error [%s]: %s", resp.Status(), string(respBody))
	}

	return c.parseSearchResponse(resp.Body)
}

// BulkIndex indexes a batch of documents using the ES bulk API. This is the
// primary write path used by the ingestion pipeline during connector syncs.
func (c *Client) BulkIndex(ctx context.Context, docs []Document, refresh bool) error {
	if len(docs) == 0 {
		return nil
	}

	var buf bytes.Buffer
	for _, doc := range docs {
		meta := map[string]any{
			"index": map[string]any{
				"_index": c.writeAlias,
				"_id":    doc.ID,
			},
		}
		metaBytes, _ := json.Marshal(meta)
		buf.Write(metaBytes)
		buf.WriteByte('\n')
		docBytes, _ := json.Marshal(doc)
		buf.Write(docBytes)
		buf.WriteByte('\n')
	}

	opts := []func(*esapi.BulkRequest){
		c.es.Bulk.WithContext(ctx),
		c.es.Bulk.WithIndex(c.writeAlias),
	}
	if refresh {
		opts = append(opts, c.es.Bulk.WithRefresh("true"))
	}

	resp, err := c.es.Bulk(bytes.NewReader(buf.Bytes()), opts...)
	if err != nil {
		return fmt.Errorf("bulk index request: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() {
		return fmt.Errorf("bulk index error [%s]", resp.Status())
	}

	c.logger.Info("bulk_index_complete",
		zap.Int("doc_count", len(docs)),
		zap.Bool("refresh", refresh),
	)
	return nil
}

// EnsureIndex creates the index with mappings if it doesn't already exist.
func (c *Client) EnsureIndex(ctx context.Context, indexName string) error {
	mapping := `{
		"mappings": {
			"properties": {
				"title":        {"type": "text", "analyzer": "english"},
				"content":      {"type": "text", "analyzer": "english"},
				"source":       {"type": "keyword"},
				"connector_id": {"type": "keyword"},
				"org_id":       {"type": "keyword"},
				"author_email": {"type": "keyword"},
				"created_at":   {"type": "date"},
				"updated_at":   {"type": "date"},
				"embedding":    {"type": "dense_vector", "dims": 768},
				"metadata":     {"type": "object", "enabled": false}
			}
		},
		"settings": {
			"number_of_shards": 3,
			"number_of_replicas": 1,
			"refresh_interval": "5s"
		}
	}`

	resp, err := c.es.Indices.Create(
		indexName,
		c.es.Indices.Create.WithContext(ctx),
		c.es.Indices.Create.WithBody(strings.NewReader(mapping)),
	)
	if err != nil {
		return fmt.Errorf("creating index: %w", err)
	}
	defer resp.Body.Close()

	if resp.IsError() && resp.StatusCode != 400 { // 400 = index already exists
		return fmt.Errorf("create index error [%s]", resp.Status())
	}
	return nil
}

func (c *Client) parseSearchResponse(body io.Reader) ([]SearchHit, error) {
	var result struct {
		Hits struct {
			Hits []struct {
				ID     string          `json:"_id"`
				Score  float64         `json:"_score"`
				Source json.RawMessage `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decoding search response: %w", err)
	}

	hits := make([]SearchHit, 0, len(result.Hits.Hits))
	for _, h := range result.Hits.Hits {
		var doc Document
		if err := json.Unmarshal(h.Source, &doc); err != nil {
			c.logger.Warn("skipping malformed hit", zap.String("id", h.ID), zap.Error(err))
			continue
		}
		hits = append(hits, SearchHit{ID: h.ID, Score: h.Score, Source: doc})
	}
	return hits, nil
}
