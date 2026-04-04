package ranking

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHybridScorer_Score(t *testing.T) {
	scorer := NewHybridScorer(0.6)

	score := scorer.Score(0.8, 0.5)
	expected := 0.6*0.8 + 0.4*0.5
	assert.InDelta(t, expected, score, 0.001)
}

func TestHybridScorer_ScoreBatch(t *testing.T) {
	scorer := NewHybridScorer(0.6)

	bm25 := []float64{10.0, 5.0, 1.0}
	vec := []float64{0.9, 0.3, 0.7}

	results := scorer.ScoreBatch(bm25, vec)
	require.Len(t, results, 3)

	// Highest BM25 should have NormBM25 = 1.0
	assert.InDelta(t, 1.0, results[0].NormBM25, 0.001)
	// Lowest BM25 should have NormBM25 = 0.0
	assert.InDelta(t, 0.0, results[2].NormBM25, 0.001)

	// All hybrid scores should be in [0, 1]
	for _, r := range results {
		assert.True(t, r.HybridScore >= 0 && r.HybridScore <= 1,
			"hybrid score out of range: %f", r.HybridScore)
	}
}

func TestHybridScorer_NaN_SingleResult(t *testing.T) {
	// Regression test for SEARCH-1: single-result queries where min == max
	// caused NaN in normalization.
	scorer := NewHybridScorer(0.6)

	bm25 := []float64{5.0}
	vec := []float64{0.8}

	results := scorer.ScoreBatch(bm25, vec)
	require.Len(t, results, 1)

	assert.False(t, math.IsNaN(results[0].HybridScore),
		"hybrid score should not be NaN for single result")
	assert.False(t, math.IsNaN(results[0].NormBM25),
		"normalized BM25 should not be NaN for single result")
	assert.InDelta(t, 0.5, results[0].NormBM25, 0.001,
		"single-value normalization should return 0.5")
}

func TestHybridScorer_NaN_IdenticalScores(t *testing.T) {
	// Another SEARCH-1 case: all BM25 scores identical.
	scorer := NewHybridScorer(0.6)

	bm25 := []float64{3.0, 3.0, 3.0}
	vec := []float64{0.5, 0.8, 0.2}

	results := scorer.ScoreBatch(bm25, vec)
	require.Len(t, results, 3)

	for _, r := range results {
		assert.False(t, math.IsNaN(r.HybridScore))
		assert.InDelta(t, 0.5, r.NormBM25, 0.001)
	}
}

func TestHybridScorer_SetAlpha(t *testing.T) {
	scorer := NewHybridScorer(0.5)

	score1 := scorer.Score(1.0, 0.0)
	assert.InDelta(t, 0.5, score1, 0.001)

	scorer.SetAlpha(1.0)
	score2 := scorer.Score(1.0, 0.0)
	assert.InDelta(t, 1.0, score2, 0.001)
}

func TestHybridScorer_InvalidAlpha(t *testing.T) {
	scorer := NewHybridScorer(-0.5)
	// Should fall back to default
	score := scorer.Score(1.0, 1.0)
	expected := DefaultAlpha*1.0 + (1-DefaultAlpha)*1.0
	assert.InDelta(t, expected, score, 0.001)
}

func TestNormalizeMinMax_Empty(t *testing.T) {
	result := normalizeMinMax(nil)
	assert.Nil(t, result)
}

func TestNormalizeVector(t *testing.T) {
	values := []float64{1.0, 0.0, -1.0, 0.5}
	normalized := normalizeVector(values)

	assert.InDelta(t, 1.0, normalized[0], 0.001)  // (1+1)/2
	assert.InDelta(t, 0.0, normalized[1], 0.001)   // zero preserved
	assert.InDelta(t, 0.0, normalized[2], 0.001)   // (-1+1)/2
	assert.InDelta(t, 0.75, normalized[3], 0.001)  // (0.5+1)/2
}
