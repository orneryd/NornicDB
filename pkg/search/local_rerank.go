// Package search provides local GGUF-based Stage-2 reranking.
//
// LocalReranker uses a BGE-style reranker model (e.g. BGE-Reranker-v2-m3) loaded
// via localllm, scoring (query, document) pairs and reordering candidates by
// relevance. It is independent of Heimdall and dedicated to search like the
// embedding model.

package search

import (
	"context"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/rerankwire"
	"github.com/orneryd/nornicdb/pkg/voyage"
)

// RerankScorer scores a (query, document) pair for relevance.
// Implementations are typically *localllm.RerankerModel (loaded from GGUF).
type RerankScorer interface {
	Score(ctx context.Context, query, document string) (float32, error)
}

// LocalRerankerConfig configures local GGUF reranker behavior.
type LocalRerankerConfig struct {
	Enabled bool

	Timeout time.Duration

	// MaxCandidates caps how many candidates are scored per query.
	MaxCandidates int

	// MaxDocChars truncates each candidate's content before scoring.
	MaxDocChars int

	// MinScore filters out candidates below this score (0 = no filter).
	MinScore float64
}

// DefaultLocalRerankerConfig returns sensible defaults for BGE-style reranking.
func DefaultLocalRerankerConfig() *LocalRerankerConfig {
	return &LocalRerankerConfig{
		Enabled:       true,
		Timeout:       15 * time.Second,
		MaxCandidates: 50,
		MaxDocChars:   512,
		MinScore:      0.0,
	}
}

// LocalReranker performs Stage-2 reranking using a local GGUF reranker model.
type LocalReranker struct {
	scorer RerankScorer
	cfg    *LocalRerankerConfig
	// admit is the required admission of the scorer's owner (the DB's
	// provider owner): every scorer call is accepted work it joins.
	admit func(context.Context) (context.Context, func(), error)
}

// UnderlyingScorer identifies the resource adopted by the DB's provider owner.
func (r *LocalReranker) UnderlyingScorer() RerankScorer { return r.scorer }

func (r *LocalReranker) beginUse(ctx context.Context) (context.Context, func(), error) {
	return r.admit(ctx)
}

// NewLocalReranker creates a reranker that uses the given scorer (e.g.
// *localllm.RerankerModel). admit is the scorer owner's admission and is
// required: there is no untracked mode.
func NewLocalReranker(scorer RerankScorer, cfg *LocalRerankerConfig, admit func(context.Context) (context.Context, func(), error)) *LocalReranker {
	if admit == nil {
		panic("search: NewLocalReranker requires its owner's admission")
	}
	if cfg == nil {
		cfg = DefaultLocalRerankerConfig()
	}
	return &LocalReranker{scorer: scorer, cfg: cfg, admit: admit}
}

// MinimumScore is the configured minimum, which runRerank applies.
func (r *LocalReranker) MinimumScore() float64 { return r.cfg.MinScore }

func (r *LocalReranker) Name() string { return "local_gguf" }

func (r *LocalReranker) Enabled() bool {
	return r != nil && r.scorer != nil && r.cfg != nil && r.cfg.Enabled
}

func (r *LocalReranker) IsAvailable(ctx context.Context) bool {
	if !r.Enabled() {
		return false
	}
	ctx, finish, err := r.beginUse(ctx)
	if err != nil {
		return false
	}
	defer finish()
	ctx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()
	_, err = r.scorer.Score(ctx, "health", "check")
	return err == nil
}

// Rerank scores each candidate with the scorer and passes on every score. A scorer
// error is an error (see Reranker).
// The caller must supply a non-nil context.
func (r *LocalReranker) Rerank(ctx context.Context, query string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	if !r.Enabled() {
		return voyage.PassThrough(candidates), nil
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	ctx, finish, useErr := r.beginUse(ctx)
	if useErr != nil {
		return nil, useErr
	}
	defer finish()

	maxCandidates := r.cfg.MaxCandidates
	if maxCandidates <= 0 {
		maxCandidates = 50
	}
	if len(candidates) > maxCandidates {
		candidates = candidates[:maxCandidates]
	}

	maxDocChars := r.cfg.MaxDocChars
	if maxDocChars <= 0 {
		maxDocChars = 512
	}

	callCtx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()

	q := strings.TrimSpace(query)
	scores := make([]rerankwire.TypedResult, 0, len(candidates))

	for i, c := range candidates {
		doc := strings.TrimSpace(c.Content)
		if len(doc) > maxDocChars {
			doc = boundedPrefix(doc, maxDocChars)
		}
		score, err := r.scorer.Score(callCtx, q, doc)
		if err != nil {
			return nil, err
		}
		scores = append(scores, rerankwire.TypedResult{Index: i, Score: float64(score)})
	}

	accepted, err := rerankwire.AcceptTyped(scores, len(candidates))
	if err != nil {
		return nil, err
	}
	answers := make([]RerankAnswer, len(accepted))
	for i, item := range accepted {
		answers[i] = rerankAnswerForIndex(candidates, item.Index, RerankScored(item.Score))
	}
	return answers, nil
}
