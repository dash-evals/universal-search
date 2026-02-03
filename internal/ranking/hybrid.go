// Package ranking implements the hybrid scoring pipeline that combines BM25
// lexical scores from Elasticsearch with dense vector similarity scores from
// the FAISS sidecar.
//
// Scoring strategy:
// The hybrid score is a weighted blend of normalized BM25 and vector scores:
//
//	hybrid_score = alpha * norm(bm25) + (1 - alpha) * norm(vector)
//
// Where alpha controls the balance between lexical and semantic matching.
// For most Dash queries, alpha=0.6 gives the best relevance (determined by
// offline evaluation against the Dash relevance judgment set).
//
// Normalization:
// Raw BM25 scores from ES are unbounded and vary by query length and index
// statistics. We normalize them to [0, 1] using min-max normalization across
// the result set. Vector scores from FAISS are already cosine similarities
// in [-1, 1], which we shift and scale to [0, 1].
package ranking

import (
	"math"
	"sync"
)

// DefaultAlpha is the default weighting between BM25 and vector scores.
// 0.6 means 60% lexical, 40% semantic. Tuned against the Dash eval set.
const DefaultAlpha = 0.6

// ScoreComponents holds the raw and normalized score components for a
// single search result, useful for debugging and analytics.
type ScoreComponents struct {
	RawBM25     float64
	RawVector   float64
	NormBM25    float64
	NormVector  float64
	HybridScore float64
}

// HybridScorer computes blended relevance scores from BM25 and vector inputs.
type HybridScorer struct {
	alpha float64
	mu    sync.RWMutex
}

// NewHybridScorer creates a scorer with the given alpha weight.
func NewHybridScorer(alpha float64) *HybridScorer {
	if alpha < 0 || alpha > 1 {
		alpha = DefaultAlpha
	}
	return &HybridScorer{alpha: alpha}
}

// Score computes the hybrid score for a single result given its BM25 and
// vector similarity scores. This is the per-result scoring path used after
// normalization has already been applied to the full result set.
func (h *HybridScorer) Score(bm25Score, vectorScore float64) float64 {
	h.mu.RLock()
	alpha := h.alpha
	h.mu.RUnlock()

	return alpha*bm25Score + (1-alpha)*vectorScore
}

// ScoreBatch normalizes and scores a full result set. This is the primary
// entry point for the retrieval layer. It normalizes both score distributions
// across the result set, then computes the hybrid blend for each result.
func (h *HybridScorer) ScoreBatch(bm25Scores, vectorScores []float64) []ScoreComponents {
	if len(bm25Scores) != len(vectorScores) {
		return nil
	}

	normBM25 := normalizeMinMax(bm25Scores)
	normVector := normalizeVector(vectorScores)

	h.mu.RLock()
	alpha := h.alpha
	h.mu.RUnlock()

	results := make([]ScoreComponents, len(bm25Scores))
	for i := range bm25Scores {
		results[i] = ScoreComponents{
			RawBM25:     bm25Scores[i],
			RawVector:   vectorScores[i],
			NormBM25:    normBM25[i],
			NormVector:  normVector[i],
			HybridScore: alpha*normBM25[i] + (1-alpha)*normVector[i],
		}
	}
	return results
}

// SetAlpha dynamically updates the scoring weight. This is used by the
// A/B testing framework to evaluate different alpha values in production.
func (h *HybridScorer) SetAlpha(alpha float64) {
	if alpha < 0 || alpha > 1 {
		return
	}
	h.mu.Lock()
	h.alpha = alpha
	h.mu.Unlock()
}

// normalizeMinMax scales values to [0, 1] using min-max normalization.
func normalizeMinMax(values []float64) []float64 {
	if len(values) == 0 {
		return nil
	}

	minVal, maxVal := values[0], values[0]
	for _, v := range values[1:] {
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
	}

	normalized := make([]float64, len(values))
	spread := maxVal - minVal

	for i, v := range values {
		normalized[i] = (v - minVal) / spread
	}
	return normalized
}

// normalizeVector shifts cosine similarity scores from [-1, 1] to [0, 1].
func normalizeVector(values []float64) []float64 {
	normalized := make([]float64, len(values))
	for i, v := range values {
		n := (v + 1.0) / 2.0
		normalized[i] = math.Max(0, math.Min(1, n))
	}
	return normalized
}
