package retrieval

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/dash-evals/universal-search/internal/index"
	"github.com/dash-evals/universal-search/internal/ranking"
)

func TestMergeResults_Deduplication(t *testing.T) {
	scorer := ranking.NewHybridScorer(0.6)
	r := &Retriever{scorer: scorer}

	esHits := []index.SearchHit{
		{ID: "doc-1", Score: 10.0, Source: index.Document{Title: "Report A"}},
		{ID: "doc-2", Score: 5.0, Source: index.Document{Title: "Report B"}},
	}
	vecHits := []VectorHit{
		{ID: "doc-1", Score: 0.9},
		{ID: "doc-3", Score: 0.8},
	}

	results := r.mergeResults(esHits, vecHits, 10)

	ids := make(map[string]bool)
	for _, res := range results {
		assert.False(t, ids[res.ID], "duplicate ID found: %s", res.ID)
		ids[res.ID] = true
	}

	// doc-1 should appear once with both BM25 and vector scores
	var doc1 *Result
	for i := range results {
		if results[i].ID == "doc-1" {
			doc1 = &results[i]
			break
		}
	}
	assert.NotNil(t, doc1)
	assert.Equal(t, 10.0, doc1.BM25Score)
	assert.Equal(t, 0.9, doc1.VectorScore)
}

func TestMergeResults_TopK(t *testing.T) {
	scorer := ranking.NewHybridScorer(0.6)
	r := &Retriever{scorer: scorer}

	esHits := make([]index.SearchHit, 20)
	for i := range esHits {
		esHits[i] = index.SearchHit{
			ID:    fmt.Sprintf("doc-%d", i),
			Score: float64(20 - i),
		}
	}

	results := r.mergeResults(esHits, nil, 5)
	assert.Len(t, results, 5)
}

func TestMergeResults_EmptyInputs(t *testing.T) {
	scorer := ranking.NewHybridScorer(0.6)
	r := &Retriever{scorer: scorer}

	results := r.mergeResults(nil, nil, 10)
	assert.Empty(t, results)
}

func TestBuildESQuery(t *testing.T) {
	r := &Retriever{}
	query := r.buildESQuery("quarterly revenue", "org-123")

	boolQuery, ok := query["bool"].(map[string]any)
	assert.True(t, ok)

	must, ok := boolQuery["must"].([]map[string]any)
	assert.True(t, ok)
	assert.Len(t, must, 1)

	filter, ok := boolQuery["filter"].([]map[string]any)
	assert.True(t, ok)
	assert.Len(t, filter, 1)
}
