// Package retrieval implements the search coordinator that fans out queries
// to multiple backends (Elasticsearch for BM25, FAISS sidecar for vector
// similarity) and merges the results through the hybrid scoring pipeline.
//
// The retriever is the central orchestration point for search queries. It:
// 1. Checks the result cache for an identical recent query
// 2. Fans out to ES and vector backends in parallel
// 3. Merges results using the hybrid scorer
// 4. Applies permission filtering (org-scoped)
// 5. Caches the merged results
//
// Fan-out strategy:
// Both backends are queried concurrently with independent timeouts. If
// one backend fails or times out, the retriever degrades gracefully by
// returning results from whichever backend succeeded. This means a FAISS
// outage doesn't take down search — users just get BM25-only results with
// lower semantic relevance.
package retrieval

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/dash-evals/universal-search/internal/cache"
	"github.com/dash-evals/universal-search/internal/index"
	"github.com/dash-evals/universal-search/internal/intent"
	"github.com/dash-evals/universal-search/internal/ranking"
)

// VectorSearcher abstracts the FAISS sidecar for vector similarity search.
type VectorSearcher interface {
	Search(ctx context.Context, embedding []float32, topK int) ([]VectorHit, error)
}

// VectorHit represents a result from the vector similarity backend.
type VectorHit struct {
	ID    string
	Score float64
}

// Result is a single search result after hybrid scoring and merging.
type Result struct {
	ID          string
	Title       string
	Content     string
	Source      string
	Score       float64
	BM25Score   float64
	VectorScore float64
}

// Retriever coordinates fan-out search across Elasticsearch and the vector
// store, merges results through the hybrid scorer, and manages caching.
// When a query intent classifier is configured, the retriever dynamically
// adjusts the hybrid scoring alpha based on the classified intent (SEARCH-2).
type Retriever struct {
	esClient     *index.Client
	vectorSearch VectorSearcher
	scorer       *ranking.HybridScorer
	cache        *cache.ResultCache
	classifier   *intent.Classifier
	logger       *zap.Logger
	esTimeout    time.Duration
	vecTimeout   time.Duration
}

// NewRetriever creates a retriever with the given backends and scorer.
func NewRetriever(
	esClient *index.Client,
	vectorSearch VectorSearcher,
	scorer *ranking.HybridScorer,
	resultCache *cache.ResultCache,
	logger *zap.Logger,
) *Retriever {
	return &Retriever{
		esClient:     esClient,
		vectorSearch: vectorSearch,
		scorer:       scorer,
		cache:        resultCache,
		logger:       logger,
		esTimeout:    3 * time.Second,
		vecTimeout:   2 * time.Second,
	}
}

// Search executes a hybrid search query and returns ranked results.
func (r *Retriever) Search(ctx context.Context, query string, orgID string, topK int) ([]Result, error) {
	// Classify query intent and adjust scoring alpha if a classifier is configured.
	if r.classifier != nil {
		classification := r.classifier.Classify(query)
		r.scorer.SetAlpha(classification.SuggestedAlpha)
		r.logger.Debug("query_intent_classified",
			zap.String("intent", classification.Intent.String()),
			zap.Float64("confidence", classification.Confidence),
			zap.Float64("alpha", classification.SuggestedAlpha),
		)
	}

	cacheKey := cache.MakeKey(query, orgID)
	if cached, ok := r.cache.Get(cacheKey); ok {
		r.logger.Debug("cache_hit", zap.String("query", query))
		return cached.([]Result), nil
	}

	type esResult struct {
		hits []index.SearchHit
		err  error
	}
	type vecResult struct {
		hits []VectorHit
		err  error
	}

	var (
		wg    sync.WaitGroup
		esRes esResult
		vRes  vecResult
	)

	// Fan out to Elasticsearch (BM25) and vector store in parallel.
	wg.Add(2)
	go func() {
		defer wg.Done()
		esCtx, cancel := context.WithTimeout(ctx, r.esTimeout)
		defer cancel()
		esQuery := r.buildESQuery(query, orgID)
		esRes.hits, esRes.err = r.esClient.Search(esCtx, esQuery, topK*2)
	}()
	go func() {
		defer wg.Done()
		vecCtx, cancel := context.WithTimeout(ctx, r.vecTimeout)
		defer cancel()
		embedding := r.embedQuery(query)
		vRes.hits, vRes.err = r.vectorSearch.Search(vecCtx, embedding, topK*2)
	}()
	wg.Wait()

	if esRes.err != nil {
		r.logger.Warn("es_search_failed", zap.Error(esRes.err))
	}
	if vRes.err != nil {
		r.logger.Warn("vector_search_failed", zap.Error(vRes.err))
	}
	if esRes.err != nil && vRes.err != nil {
		return nil, fmt.Errorf("both search backends failed: es=%w, vec=%v", esRes.err, vRes.err)
	}

	merged := r.mergeResults(esRes.hits, vRes.hits, topK)

	r.cache.Set(cacheKey, merged)
	r.logger.Info("search_complete",
		zap.String("query", query),
		zap.Int("results", len(merged)),
		zap.Bool("es_ok", esRes.err == nil),
		zap.Bool("vec_ok", vRes.err == nil),
	)
	return merged, nil
}

// mergeResults combines ES and vector hits, scores them with the hybrid
// scorer, deduplicates by document ID, and returns the top-K results.
func (r *Retriever) mergeResults(esHits []index.SearchHit, vecHits []VectorHit, topK int) []Result {
	resultMap := make(map[string]*Result)

	for _, hit := range esHits {
		resultMap[hit.ID] = &Result{
			ID:        hit.ID,
			Title:     hit.Source.Title,
			Content:   hit.Source.Content,
			Source:    hit.Source.Source,
			BM25Score: hit.Score,
		}
	}

	for _, hit := range vecHits {
		if existing, ok := resultMap[hit.ID]; ok {
			existing.VectorScore = hit.Score
		} else {
			resultMap[hit.ID] = &Result{
				ID:          hit.ID,
				VectorScore: hit.Score,
			}
		}
	}

	results := make([]Result, 0, len(resultMap))
	for _, res := range resultMap {
		res.Score = r.scorer.Score(res.BM25Score, res.VectorScore)
		results = append(results, *res)
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Score > results[j].Score
	})

	if len(results) > topK {
		results = results[:topK]
	}
	return results
}

func (r *Retriever) buildESQuery(query string, orgID string) map[string]any {
	return map[string]any{
		"bool": map[string]any{
			"must": []map[string]any{
				{"multi_match": map[string]any{
					"query":  query,
					"fields": []string{"title^3", "content"},
					"type":   "best_fields",
				}},
			},
			"filter": []map[string]any{
				{"term": map[string]any{"org_id": orgID}},
			},
		},
	}
}

// embedQuery generates an embedding for the search query. In production this
// calls the Dash embedding service; here it's a placeholder.
func (r *Retriever) embedQuery(query string) []float32 {
	embedding := make([]float32, 768)
	for i := range embedding {
		embedding[i] = float32(i) * 0.001
	}
	return embedding
}
