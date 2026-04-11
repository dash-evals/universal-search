// Package intent implements query intent classification for search routing.
//
// Not every search query should be handled the same way. A navigational
// query like "Q1 budget spreadsheet" is best served by BM25 title matching,
// while an informational query like "how does our deployment process work"
// benefits more from semantic vector search. The intent classifier analyzes
// the query and routes it to the optimal retrieval strategy.
//
// Intent categories:
//
//   - Navigational: user is looking for a specific known document
//     Signals: proper nouns, file extensions, exact titles
//     Routing: BM25-heavy (alpha=0.8)
//
//   - Informational: user is asking a question or exploring a topic
//     Signals: question words, abstract concepts, how/why/what
//     Routing: vector-heavy (alpha=0.3)
//
//   - File lookup: user wants to find a file by attributes
//     Signals: "uploaded by", "shared with", date references, author names
//     Routing: metadata filter + BM25 (alpha=0.7)
//
// Classification approach:
// We use a two-stage pipeline: a fast rule-based pre-classifier that catches
// obvious patterns (file extensions, question words), followed by a lightweight
// logistic regression model trained on Dash query logs. The model score is
// blended with the rule-based signal to produce the final intent.
//
// This is being built for SEARCH-2 to replace the current fixed-alpha scoring.
package intent

import (
	"math"
	"regexp"
	"strings"
)

// Intent represents the classified intent of a search query.
type Intent int

const (
	Navigational Intent = iota
	Informational
	FileLookup
	Unknown
)

// String returns a human-readable name for the intent.
func (i Intent) String() string {
	switch i {
	case Navigational:
		return "navigational"
	case Informational:
		return "informational"
	case FileLookup:
		return "file_lookup"
	default:
		return "unknown"
	}
}

// ClassificationResult holds the classified intent and scoring metadata.
type ClassificationResult struct {
	Intent     Intent
	Confidence float64
	RuleScore  float64
	ModelScore float64
	SuggestedAlpha float64
}

var (
	questionWords = regexp.MustCompile(`(?i)^(how|what|why|when|where|who|which|can|does|is|are)\b`)
	fileExtensions = regexp.MustCompile(`(?i)\.(pdf|doc|docx|xlsx|pptx|txt|csv|md|jpg|png)$`)
	fileLookupPatterns = regexp.MustCompile(`(?i)(uploaded by|shared with|created by|modified|last week|yesterday|from \w+@)`)
)

// Classifier determines query intent and suggests scoring parameters.
type Classifier struct {
	modelWeights []float64
	modelBias    float64
}

// NewClassifier creates a classifier with pre-trained model weights.
// In production, weights are loaded from the model registry at startup.
func NewClassifier() *Classifier {
	return &Classifier{
		modelWeights: []float64{0.3, -0.5, 0.2, 0.4, -0.3},
		modelBias:    0.1,
	}
}

// Classify analyzes a query and returns the predicted intent with a
// suggested alpha for the hybrid scorer.
func (c *Classifier) Classify(query string) ClassificationResult {
	ruleResult := c.ruleBasedClassify(query)
	modelResult := c.modelClassify(query)

	// Blend rule-based and model scores. Rules take precedence when
	// they have high confidence (e.g., file extension match).
	blendedConfidence := 0.6*ruleResult.Confidence + 0.4*modelResult.Confidence
	
	var finalIntent Intent
	if ruleResult.Confidence > 0.8 {
		finalIntent = ruleResult.Intent
	} else if modelResult.Confidence > 0.7 {
		finalIntent = modelResult.Intent
	} else {
		finalIntent = ruleResult.Intent
	}

	return ClassificationResult{
		Intent:         finalIntent,
		Confidence:     blendedConfidence,
		RuleScore:      ruleResult.Confidence,
		ModelScore:     modelResult.Confidence,
		SuggestedAlpha: alphaForIntent(finalIntent),
	}
}

func (c *Classifier) ruleBasedClassify(query string) ClassificationResult {
	query = strings.TrimSpace(query)

	if fileExtensions.MatchString(query) {
		return ClassificationResult{Intent: Navigational, Confidence: 0.95}
	}

	if questionWords.MatchString(query) {
		return ClassificationResult{Intent: Informational, Confidence: 0.85}
	}

	if fileLookupPatterns.MatchString(query) {
		return ClassificationResult{Intent: FileLookup, Confidence: 0.80}
	}

	words := strings.Fields(query)
	if len(words) <= 3 {
		return ClassificationResult{Intent: Navigational, Confidence: 0.60}
	}

	return ClassificationResult{Intent: Unknown, Confidence: 0.30}
}

func (c *Classifier) modelClassify(query string) ClassificationResult {
	features := c.extractFeatures(query)
	score := c.modelBias
	for i, w := range c.modelWeights {
		if i < len(features) {
			score += w * features[i]
		}
	}
	prob := sigmoid(score)

	var intent Intent
	switch {
	case prob > 0.7:
		intent = Informational
	case prob < 0.3:
		intent = Navigational
	default:
		intent = Unknown
	}

	return ClassificationResult{Intent: intent, Confidence: math.Abs(prob - 0.5) * 2}
}

func (c *Classifier) extractFeatures(query string) []float64 {
	words := strings.Fields(query)
	return []float64{
		float64(len(words)),
		boolToFloat(questionWords.MatchString(query)),
		boolToFloat(fileExtensions.MatchString(query)),
		float64(strings.Count(query, " ")),
		boolToFloat(strings.Contains(query, "?")),
	}
}

func alphaForIntent(intent Intent) float64 {
	switch intent {
	case Navigational:
		return 0.8
	case Informational:
		return 0.3
	case FileLookup:
		return 0.7
	default:
		return 0.6
	}
}

func sigmoid(x float64) float64 {
	return 1.0 / (1.0 + math.Exp(-x))
}

func boolToFloat(b bool) float64 {
	if b {
		return 1.0
	}
	return 0.0
}
