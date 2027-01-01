package search

import (
	"context"
	"errors"
	"math"
	"testing"
)

// mockScorer returns fixed scores for testing.
type mockScorer map[string]float32

func (m mockScorer) Score(ctx context.Context, query, document string) (float32, error) {
	key := query + "|" + document
	if s, ok := m[key]; ok {
		return s, nil
	}
	return 0.5, nil
}

func TestLocalReranker_Enabled(t *testing.T) {
	scorer := mockScorer{}
	cfg := DefaultLocalRerankerConfig()
	cfg.Enabled = false
	r := NewLocalReranker(scorer, cfg, testRerankAdmission())
	if r.Enabled() {
		t.Error("expected disabled when config.Enabled=false")
	}
	cfg.Enabled = true
	r = NewLocalReranker(scorer, cfg, testRerankAdmission())
	if !r.Enabled() {
		t.Error("expected enabled when config.Enabled=true and scorer non-nil")
	}
	r = NewLocalReranker(nil, cfg, testRerankAdmission())
	if r.Enabled() {
		t.Error("expected disabled when scorer is nil")
	}
}

func TestLocalReranker_Name(t *testing.T) {
	r := NewLocalReranker(mockScorer{}, nil, testRerankAdmission())
	if got := r.Name(); got != "local_gguf" {
		t.Errorf("Name() = %q, want local_gguf", got)
	}
}

func TestLocalReranker_IsAvailable(t *testing.T) {
	cfg := DefaultLocalRerankerConfig()
	cfg.Enabled = true

	okReranker := NewLocalReranker(mockScorer{
		"health|check": 0.9,
	}, cfg, testRerankAdmission())
	if !okReranker.IsAvailable(context.Background()) {
		t.Fatal("expected IsAvailable true when health check scoring succeeds")
	}

	badReranker := NewLocalReranker(failingScorer{}, cfg, testRerankAdmission())
	if badReranker.IsAvailable(context.Background()) {
		t.Fatal("expected IsAvailable false when health check scoring fails")
	}

	var nilReranker *LocalReranker
	if nilReranker.IsAvailable(context.Background()) {
		t.Fatal("expected IsAvailable false for nil reranker")
	}
}

func TestLocalReranker_RerankDisabledPassThrough(t *testing.T) {
	candidates := []RerankCandidate{{ID: "a", Content: "alpha", Score: 0.7}}

	var nilReranker *LocalReranker
	results, err := nilReranker.Rerank(context.Background(), "query", candidates)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].ID != "a" || results[0].Verdict.Judged() {
		t.Fatalf("nil reranker pass-through = %#v", results)
	}

	cfg := DefaultLocalRerankerConfig()
	cfg.Enabled = false
	disabled := NewLocalReranker(mockScorer{}, cfg, testRerankAdmission())
	results, err = disabled.Rerank(context.Background(), "query", candidates)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].ID != "a" || results[0].Verdict.Judged() {
		t.Fatalf("disabled reranker pass-through = %#v", results)
	}
}

func TestLocalReranker_Rerank_EmptyCandidates(t *testing.T) {
	r := NewLocalReranker(mockScorer{}, DefaultLocalRerankerConfig(), testRerankAdmission())
	got, err := r.Rerank(context.Background(), "q", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Errorf("Rerank(nil) = %v, want nil", got)
	}
	got, _ = r.Rerank(context.Background(), "q", []RerankCandidate{})
	if len(got) != 0 {
		t.Errorf("Rerank(empty) = %d results, want 0", len(got))
	}
}

func TestLocalReranker_Rerank_ScoresGiveTheOrder(t *testing.T) {
	scorer := mockScorer{
		"q|docA": 0.2,
		"q|docB": 0.9,
		"q|docC": 0.5,
	}
	cfg := DefaultLocalRerankerConfig()
	cfg.Enabled = true
	r := NewLocalReranker(scorer, cfg, testRerankAdmission())

	candidates := []RerankCandidate{
		{ID: "a", Content: "docA", Score: 0.1},
		{ID: "b", Content: "docB", Score: 0.2},
		{ID: "c", Content: "docC", Score: 0.3},
	}
	results, err := r.Rerank(context.Background(), "q", candidates)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	// Every score is passed on; runRerank makes the order B (0.9), C (0.5), A (0.2).
	outcome := NewService(nil, DefaultVectorDimensions, nil).rerankWith(t.Context(), r, "q", candidates, rerankRunOptions{})
	ranked := outcome.results(candidates)
	if len(ranked) != 3 {
		t.Fatalf("got %d rows, want 3", len(ranked))
	}
	eps := 1e-5
	if ranked[0].ID != "b" || ranked[0].FinalScore < 0.9-eps || ranked[0].FinalScore > 0.9+eps {
		t.Errorf("first result: id=%s score=%.4f, want id=b score=0.90", ranked[0].ID, ranked[0].FinalScore)
	}
	if ranked[1].ID != "c" || ranked[1].FinalScore < 0.5-eps || ranked[1].FinalScore > 0.5+eps {
		t.Errorf("second result: id=%s score=%.4f, want id=c score=0.50", ranked[1].ID, ranked[1].FinalScore)
	}
	if ranked[2].ID != "a" || ranked[2].FinalScore < 0.2-eps || ranked[2].FinalScore > 0.2+eps {
		t.Errorf("third result: id=%s score=%.4f, want id=a score=0.20", ranked[2].ID, ranked[2].FinalScore)
	}
}

// A scorer error is reported, so the search can fall back and say so.
func TestLocalReranker_Rerank_ScorerErrorIsReported(t *testing.T) {
	scorer := &failingScorer{}
	cfg := DefaultLocalRerankerConfig()
	cfg.Enabled = true
	r := NewLocalReranker(scorer, cfg, testRerankAdmission())
	candidates := []RerankCandidate{
		{ID: "a", Content: "docA", Score: 0.5},
	}
	results, err := r.Rerank(context.Background(), "q", candidates)
	if err == nil {
		t.Fatalf("expected the scorer error, got results %v", results)
	}
	if results != nil {
		t.Errorf("expected no results on scorer error: got %v", results)
	}
}

type failingScorer struct{}

func (failingScorer) Score(context.Context, string, string) (float32, error) {
	return 0, context.DeadlineExceeded
}

type captureScorer struct {
	queries []string
	docs    []string
	score   float32
}

type contextScorer func(context.Context, string, string) (float32, error)

func (s contextScorer) Score(ctx context.Context, query, document string) (float32, error) {
	return s(ctx, query, document)
}

func TestLocalReranker_RetainsRequestContext(t *testing.T) {
	type key struct{}
	ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "request"))
	scorer := contextScorer(func(actual context.Context, _, _ string) (float32, error) {
		if actual.Value(key{}) != "request" {
			t.Fatal("scorer lost the request values")
		}
		cancel()
		return 0, actual.Err()
	})
	admitted, finished := false, false
	r := NewLocalReranker(scorer, DefaultLocalRerankerConfig(), func(actual context.Context) (context.Context, func(), error) {
		if actual != ctx {
			t.Fatal("admission replaced the request")
		}
		admitted = true
		return actual, func() { finished = true }, nil
	})
	results, err := r.Rerank(ctx, "query", []RerankCandidate{{ID: "one", Content: "document"}})
	if !errors.Is(err, context.Canceled) || results != nil || !admitted || !finished {
		t.Fatalf("results=%v err=%v admitted=%v finished=%v", results, err, admitted, finished)
	}
}

func (c *captureScorer) Score(ctx context.Context, query, document string) (float32, error) {
	c.queries = append(c.queries, query)
	c.docs = append(c.docs, document)
	return c.score, nil
}

func TestLocalReranker_RerankCapsAndTruncates(t *testing.T) {
	scorer := &captureScorer{score: 0.75}
	cfg := &LocalRerankerConfig{
		Enabled:       true,
		Timeout:       0,
		MaxCandidates: 1,
		MaxDocChars:   3,
	}
	r := NewLocalReranker(scorer, cfg, testRerankAdmission())

	results, err := r.Rerank(t.Context(), " query ", []RerankCandidate{
		{ID: "a", Content: " abcdef ", Score: 0.1},
		{ID: "b", Content: "second", Score: 0.2},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].ID != "a" {
		t.Fatalf("got results %#v, want only candidate a", results)
	}
	if len(scorer.queries) != 1 || scorer.queries[0] != "query" {
		t.Fatalf("queries = %#v, want trimmed query", scorer.queries)
	}
	if len(scorer.docs) != 1 || scorer.docs[0] != "abc" {
		t.Fatalf("docs = %#v, want truncated document", scorer.docs)
	}
}

func TestLocalReranker_RerankAllFilteredStaysVisibleForValidation(t *testing.T) {
	cfg := &LocalRerankerConfig{
		Enabled:       true,
		Timeout:       0,
		MaxCandidates: 0,
		MaxDocChars:   0,
		MinScore:      0.5,
	}
	r := NewLocalReranker(&captureScorer{score: 0.1}, cfg, testRerankAdmission())
	candidates := []RerankCandidate{
		{ID: "a", Content: "alpha", Score: 0.9},
		{ID: "b", Content: "beta", Score: 0.8},
	}

	results, err := r.Rerank(context.Background(), "query", candidates)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("expected complete raw results, got %#v", results)
	}
	seen := make(map[string]bool, len(results))
	for _, result := range results {
		seen[result.ID] = true
		if math.Abs(result.Verdict.Score.Value-0.1) > 1e-6 {
			t.Fatalf("expected the scorer's score, got %#v", results)
		}
	}
	if !seen["a"] || !seen["b"] {
		t.Fatalf("expected both candidate identities, got %#v", results)
	}
}
