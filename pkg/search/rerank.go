// Package search provides cross-encoder reranking for improved search quality.
//
// Cross-encoder reranking is a two-stage retrieval approach:
//
//  1. Stage 1 (Fast): Bi-encoder retrieval - vector similarity + BM25
//     - Uses pre-computed embeddings for O(log N) search
//     - Returns top-K candidates (e.g., 100)
//
//  2. Stage 2 (Accurate): Cross-encoder reranking
//     - Passes (query, document) pairs through a cross-encoder model
//     - Model sees both query and document together → more accurate
//     - Re-scores and re-ranks the top-K candidates
//     - Returns final top-N results (e.g., 10)
//
// Why Cross-Encoder?
//
// Bi-encoders (like embeddings) encode query and document separately:
//
//	query_emb  = encode(query)
//	doc_emb    = encode(document)
//	score      = cosine(query_emb, doc_emb)
//
// Cross-encoders encode them together:
//
//	score = cross_encode(query, document)  // sees interaction!
//
// The cross-encoder can capture fine-grained semantic relationships that
// bi-encoders miss, but it's slower (O(N) vs O(log N)).
//
// ELI12 (Explain Like I'm 12):
//
// Imagine finding a book in a library:
//
//   - Bi-encoder (Stage 1): Like using the card catalog.
//     Fast lookup by category/keywords, but might miss nuances.
//
//   - Cross-encoder (Stage 2): Like actually reading each book's summary.
//     More accurate, but takes longer. So we only do it for the
//     top candidates from Stage 1.
//
// Reference: Nogueira & Cho (2019)
// "Passage Re-ranking with BERT"
package search

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/rerankwire"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/voyage"
)

// Reranker is a Stage-2 reranking component.
//
// When reranking cannot be performed (service unavailable, unusable
// response, timeout), Rerank returns an error instead of a pass-through
// ranking. The Service owns the fail-open: a search keeps its fused order and
// reports the fallback (SearchFallbackRerankFailed), and RerankCandidates
// returns that canonical failure through its existing error result. A disabled
// built-in reranker answers about every candidate without a verdict.
type Reranker interface {
	// Name identifies the reranker implementation for observability.
	// Examples: "cross_encoder", "heimdall_llm".
	Name() string

	// Enabled indicates whether reranking is configured/enabled. Keep it cheap: a
	// search with RerankEnabled can ask also if it then reranks nothing.
	Enabled() bool

	// IsAvailable reports whether the reranker can be reached. Keep it cheap: a search
	// asks once before its first Rerank, and a cursor again for each page that needs one, at most
	// twice for the first. A question in several query chunks is a search for each, until one
	// can't reach the reranker.
	IsAvailable(ctx context.Context) bool

	// Rerank returns what the reranker said about the candidates: for each one it
	// answered about, a score (RerankScored) or, if it gave only an order, a place
	// in it (RerankPlaced). Any subset of the candidates, each at most once, in any
	// sequence, but not none: an empty answer is a failure. To judge nobody, answer
	// with an empty verdict. With many candidates set OriginalRank, or each one is
	// looked for by its ID. An implementation doesn't sort, filter, complete or make up
	// anything; runRerank alone does that, the same for every reranker.
	Rerank(ctx context.Context, query string, candidates []RerankCandidate) ([]RerankAnswer, error)
}

// RerankMinimum is implemented by a reranker that is configured with a minimum score.
// runRerank leaves out candidates that it scored lower; 0 is no minimum.
type RerankMinimum interface {
	MinimumScore() float64
}

// CrossEncoderConfig configures the cross-encoder reranker.
type CrossEncoderConfig struct {
	// Enabled turns on cross-encoder reranking
	Enabled bool

	// APIURL is the reranking service endpoint
	// Supports: Cohere, HuggingFace TEI, local models
	APIURL string

	// APIKey for authentication (if required)
	APIKey string

	// Model name (e.g., "cross-encoder/ms-marco-MiniLM-L-6-v2")
	Model string

	// TopK is how many candidates to rerank (default: 100)
	TopK int

	// Timeout for reranking requests
	Timeout time.Duration

	// MinScore is the minimum rerank score to include; 0 includes every score
	MinScore float64
}

// DefaultCrossEncoderConfig returns sensible defaults.
func DefaultCrossEncoderConfig() *CrossEncoderConfig {
	return &CrossEncoderConfig{
		Enabled:  false,
		APIURL:   "http://localhost:8081/rerank",
		Model:    "cross-encoder/ms-marco-MiniLM-L-6-v2",
		TopK:     100,
		Timeout:  30 * time.Second,
		MinScore: 0.0,
	}
}

// CrossEncoder performs cross-encoder reranking.
type CrossEncoder struct {
	config *CrossEncoderConfig
	client *http.Client
}

// MinimumScore is the configured minimum, which runRerank applies.
func (ce *CrossEncoder) MinimumScore() float64 { return ce.config.MinScore }

func (ce *CrossEncoder) Name() string { return "cross_encoder" }

func (ce *CrossEncoder) Enabled() bool {
	return ce != nil && ce.config != nil && ce.config.Enabled
}

// NewCrossEncoder creates a new cross-encoder reranker.
func NewCrossEncoder(config *CrossEncoderConfig) *CrossEncoder {
	if config == nil {
		config = DefaultCrossEncoderConfig()
	}

	return &CrossEncoder{
		config: config,
		client: &http.Client{
			Timeout: config.Timeout,
		},
	}
}

// RerankCandidate represents a document to be reranked.
type RerankCandidate = voyage.Candidate

// RerankAnswer is a reranker's answer about one candidate, RerankVerdict what it says, and
// RerankScore the score in it, or none.
type (
	RerankAnswer  = voyage.RerankAnswer
	RerankVerdict = voyage.RerankVerdict
	RerankScore   = voyage.RerankScore
)

// RerankScored is the verdict of a reranker that scored the candidate.
func RerankScored(score float64) RerankVerdict { return voyage.Scored(score) }

// RerankPlaced is the verdict of a reranker that gave an order without scores; place
// starts at 1.
func RerankPlaced(place int) RerankVerdict { return voyage.Placed(place) }

// RerankResult is one row of RerankCandidates, in the order to show them.
type RerankResult struct {
	ID           string
	Content      string
	OriginalRank int
	NewRank      int
	// BiScore is the score the candidate was given.
	BiScore float64
	// CrossScore is the reranker's score. It means nothing unless Scored is true.
	CrossScore float64
	// FinalScore is CrossScore if the reranker gave one, else BiScore.
	FinalScore float64
	// Filtered is always false: a candidate below a minimum isn't returned.
	Filtered bool `json:"-"`
	// Scored says that the reranker gave the candidate a score.
	Scored bool
	// Placed says that the row's place comes from an order that the reranker gave.
	Placed bool
}

// rerankAnswerForIndex is the answer about the candidate at index. An index outside the
// candidates stays visible for runRerank, which rejects the whole answer.
func rerankAnswerForIndex(candidates []RerankCandidate, index int, verdict RerankVerdict) RerankAnswer {
	answer := RerankAnswer{OriginalRank: index + 1, Verdict: verdict}
	if index >= 0 && index < len(candidates) {
		answer.ID = candidates[index].ID
	}
	return answer
}

// Rerank asks the service for the candidates' scores and passes on what it answered.
func (ce *CrossEncoder) Rerank(ctx context.Context, query string, candidates []RerankCandidate) (_ []RerankAnswer, err error) {
	if ce == nil || ce.config == nil || !ce.config.Enabled {
		return voyage.PassThrough(candidates), nil
	}

	if len(candidates) == 0 {
		return []RerankAnswer{}, nil
	}

	defer func() {
		err = observability.RedactClientError(err, ce.config.APIURL, ce.config.APIKey)
	}()

	// Limit candidates to TopK (if configured)
	topK := ce.config.TopK
	if topK <= 0 {
		topK = 100 // Default
	}
	if len(candidates) > topK {
		candidates = candidates[:topK]
	}

	// Build request body - supports multiple formats
	// Format 1: Cohere-style
	// Format 2: HuggingFace TEI-style
	// Format 3: Simple pairs format

	documents := make([]string, len(candidates))
	for i, c := range candidates {
		documents[i] = c.Content
	}

	// Try Cohere format first (most common)
	reqBody := map[string]interface{}{
		"query":     query,
		"documents": documents,
		"model":     ce.config.Model,
		"top_n":     len(documents),
	}

	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, localizedError(localization.SearchRerankRequestMarshalFailed(err), err)
	}

	endpoint, err := observability.ComposeRequestURL(ce.config.APIURL, "", observability.AppendRequestRoute)
	if err != nil {
		return nil, localizedError(localization.SearchRerankRequestCreationFailed(err), err)
	}
	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, localizedError(localization.SearchRerankRequestCreationFailed(err), err)
	}

	req.Header.Set("Content-Type", "application/json")
	ce.authorize(req)

	resp, err := ce.client.Do(req)
	if err != nil {
		return nil, localizedError(localization.SearchRerankRequestFailed(err), err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, localizedError(localization.SearchRerankAPIStatus(resp.StatusCode), nil)
	}

	// Parse response - handle multiple formats
	var result struct {
		// Cohere format
		Results []rerankwire.IndexedResult `json:"results"`

		// HuggingFace TEI format
		Scores []rerankwire.Required[float64] `json:"scores"`

		// Simple format
		Rankings []rerankwire.IndexedResult `json:"rankings"`
	}

	if err := rerankwire.DecodeResponse(resp.Body, &result); err != nil {
		return nil, localizedError(localization.SearchRerankResponseParseFailed(err), err)
	}

	accepted, err := rerankwire.AcceptCrossEncoder(result.Results, result.Scores, result.Rankings, len(candidates))
	if err != nil {
		return nil, err
	}
	answers := make([]RerankAnswer, len(accepted))
	for i, item := range accepted {
		answers[i] = rerankAnswerForIndex(candidates, item.Index, RerankScored(item.Score))
	}
	return answers, nil
}

// IsAvailable reports whether the server of the reranker can be reached: it answers at all, and not
// with a failure of its own (5xx), as one does that is still loading. It needn't have a health
// address, and whether the key is right is for the rerank to show.
func (ce *CrossEncoder) IsAvailable(ctx context.Context) bool {
	if !ce.config.Enabled {
		return false
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	configured, err := url.Parse(ce.config.APIURL)
	if err != nil {
		return false
	}
	healthPath := strings.TrimSuffix(configured.EscapedPath(), "/rerank") + "/health"
	healthURL, err := observability.ComposeRequestURL(ce.config.APIURL, healthPath, observability.MergeRequestFollowup)
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, "GET", healthURL, nil)
	if err != nil {
		return false
	}
	ce.authorize(req)

	resp, err := ce.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	return resp.StatusCode < http.StatusInternalServerError
}

// authorize gives every request to the server the same key.
func (ce *CrossEncoder) authorize(req *http.Request) {
	if ce.config.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+ce.config.APIKey)
	}
}

// Config returns the current configuration.
func (ce *CrossEncoder) Config() *CrossEncoderConfig {
	return ce.config
}
