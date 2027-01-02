package search

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// minimumPathReranker gives every candidate the same score, fails, or
// returns nothing, so each rerank outcome path can be reached through the
// public APIs.
type minimumPathReranker struct {
	disabled bool
	score    float64
	err      error
	empty    bool
}

func (minimumPathReranker) Name() string                     { return "minimum-path" }
func (r minimumPathReranker) Enabled() bool                  { return !r.disabled }
func (minimumPathReranker) IsAvailable(context.Context) bool { return true }
func (r minimumPathReranker) Rerank(_ context.Context, _ string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	if r.err != nil {
		return nil, r.err
	}
	if r.empty {
		return nil, nil
	}
	results := make([]RerankAnswer, 0, len(candidates))
	for index, candidate := range candidates {
		results = append(results, RerankAnswer{ID: candidate.ID, OriginalRank: index + 1, Verdict: RerankScored(r.score)})
	}
	return results, nil
}

// For explicit candidates RerankMinScore is a floor on every returned row's
// final score on every outcome path: the reranker's score, alike or not, and
// without a rerank the candidate's own.
func TestRerankCandidatesMinimumGovernsEveryOutcomePath(t *testing.T) {
	candidates := func(scores ...float64) []RerankCandidate {
		out := make([]RerankCandidate, len(scores))
		for index, score := range scores {
			id := string(rune('a' + index))
			out[index] = RerankCandidate{ID: id, Content: "text " + id, Score: score}
		}
		return out
	}
	withoutContent := func(in []RerankCandidate) []RerankCandidate {
		for index := range in {
			in[index].Content = ""
		}
		return in
	}
	for _, testCase := range []struct {
		name       string
		reranker   minimumPathReranker
		candidates []RerankCandidate
		minScore   float64
		wantIDs    []string
		wantScores []float64
	}{
		{name: "scores alike below the minimum", reranker: minimumPathReranker{score: 0.2}, candidates: candidates(0.9, 0.3, 0.5), minScore: 0.5, wantIDs: []string{}},
		{name: "scores alike above the minimum", reranker: minimumPathReranker{score: 0.7}, candidates: candidates(0.1, 0.3), minScore: 0.5, wantIDs: []string{"a", "b"}, wantScores: []float64{0.7, 0.7}},
		{name: "scores alike without a minimum", reranker: minimumPathReranker{score: 0.2}, candidates: candidates(0.9, 0.3), wantIDs: []string{"a", "b"}, wantScores: []float64{0.2, 0.2}},
		{name: "one candidate below the minimum", reranker: minimumPathReranker{score: 0.2}, candidates: candidates(0.9), minScore: 0.5, wantIDs: []string{}},
		{name: "no candidate text", reranker: minimumPathReranker{score: 0.2}, candidates: withoutContent(candidates(0.9, 0.3)), minScore: 0.5, wantIDs: []string{"a"}, wantScores: []float64{0.9}},
		{name: "reranker disabled", reranker: minimumPathReranker{disabled: true}, candidates: candidates(0.9, 0.3), minScore: 0.5, wantIDs: []string{"a"}, wantScores: []float64{0.9}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			service := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 2, nil)
			t.Cleanup(func() { _ = service.Close() })
			service.SetReranker(testCase.reranker)
			options := DefaultSearchOptions()
			options.RerankMinScore = testCase.minScore
			results, err := service.RerankCandidates(context.Background(), "query", testCase.candidates, options)
			require.NoError(t, err)
			ids := make([]string, 0, len(results))
			for index, result := range results {
				ids = append(ids, result.ID)
				require.GreaterOrEqual(t, result.FinalScore, testCase.minScore)
				require.Equal(t, index+1, result.NewRank)
				if testCase.wantScores != nil {
					require.Equal(t, testCase.wantScores[index], result.FinalScore)
				}
			}
			require.Equal(t, testCase.wantIDs, ids)
		})
	}

	// An explicit rerank whose provider fails or answers nothing is an error,
	// whatever the minimum.
	for name, reranker := range map[string]minimumPathReranker{
		"provider error": {err: errors.New("provider down")},
		"provider empty": {empty: true},
	} {
		t.Run(name, func(t *testing.T) {
			service := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 2, nil)
			t.Cleanup(func() { _ = service.Close() })
			service.SetReranker(reranker)
			options := DefaultSearchOptions()
			options.RerankMinScore = 0.5
			results, err := service.RerankCandidates(context.Background(), "query", candidates(0.9, 0.3), options)
			require.Error(t, err)
			require.Nil(t, results)
		})
	}
}

// A node search fallback without rerank output keeps the fused order and RRF
// scores, unfiltered by the rerank minimum, and reports why it fell back.
func TestNodeSearchFallbackWithoutRerankOutputIgnoresMinimum(t *testing.T) {
	newService := func(t *testing.T) *Service {
		t.Helper()
		engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "nornic")
		service := NewService(engine, 2, nil)
		t.Cleanup(func() { _ = service.Close() })
		for index, fixture := range []struct {
			content   string
			embedding []float32
		}{
			{content: "query query query alpha", embedding: []float32{1, 0}},
			{content: "query query beta", embedding: []float32{0.9, 0.1}},
			{content: "query gamma", embedding: []float32{0.8, 0.2}},
		} {
			node := &storage.Node{
				ID: storage.NodeID(string(rune('a' + index))), Labels: []string{"Doc"},
				Properties: map[string]any{"content": fixture.content}, ChunkEmbeddings: [][]float32{fixture.embedding},
			}
			_, err := engine.CreateNode(t.Context(), node)
			require.NoError(t, err)
			require.NoError(t, service.IndexNode(node))
		}
		return service
	}
	for _, testCase := range []struct {
		name     string
		reranker minimumPathReranker
		reason   SearchFallbackReason
	}{
		{name: "provider error", reranker: minimumPathReranker{err: errors.New("provider down")}, reason: SearchFallbackRerankFailed},
		{name: "provider empty", reranker: minimumPathReranker{empty: true}, reason: SearchFallbackRerankFailed},
		{name: "reranker disabled", reranker: minimumPathReranker{disabled: true}, reason: SearchFallbackNone},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			service := newService(t)
			options := DefaultSearchOptions()
			options.Limit = 3
			options.RerankTopK = 3
			options.MinRRFScore = 0
			query := "query"
			baseline, err := service.Search(context.Background(), query, []float32{1, 0}, options)
			require.NoError(t, err)
			require.Len(t, baseline.Results, 3)
			require.Greater(t, baseline.Results[0].Score, baseline.Results[1].Score)

			service.SetReranker(testCase.reranker)
			options.RerankEnabled = true
			// Between the first and second fused scores, and above every one.
			for _, minimum := range []float64{(baseline.Results[0].Score + baseline.Results[1].Score) / 2, baseline.Results[0].Score + 1} {
				options.RerankMinScore = minimum
				response, err := service.Search(context.Background(), query, []float32{1, 0}, options)
				require.NoError(t, err)
				require.Equal(t, testCase.reason, response.FallbackReason)
				require.Equal(t, testCase.reason != SearchFallbackNone, response.FallbackTriggered)
				require.False(t, strings.HasSuffix(response.SearchMethod, "+rerank"), response.SearchMethod)
				require.Equal(t, reviewerSearchResultIDs(baseline.Results), reviewerSearchResultIDs(response.Results))
				for index, result := range response.Results {
					require.Equal(t, baseline.Results[index].Score, result.Score)
				}
			}
		})
	}
}

// Scores alike keep the order of the search and its scores, but the minimum is compared with
// what the reranker said.
func TestNodeSearchWithScoresAlikeObeysMinimum(t *testing.T) {
	service := newHybridRerankBudgetService(t, 3)
	service.SetSearchResultCachePolicy(0, 0)
	options := DefaultSearchOptions()
	options.Limit, options.RerankTopK, options.MinRRFScore = 3, 3, 0
	want, err := service.Search(t.Context(), "library transcript", []float32{1, 0}, options)
	require.NoError(t, err)
	require.Len(t, want.Results, 3)
	service.SetReranker(minimumPathReranker{score: 0.2})
	options.RerankEnabled = true
	for minimum, rows := range map[float64]int{0: 3, 0.2: 3, 0.21: 0} {
		options.RerankMinScore = minimum
		got, err := service.Search(t.Context(), "library transcript", []float32{1, 0}, options)
		require.NoError(t, err)
		require.Equal(t, SearchFallbackRerankScoresFlat, got.FallbackReason)
		require.Equal(t, want.SearchMethod, got.SearchMethod)
		require.Len(t, got.Results, rows, "minimum %v", minimum)
		for index, result := range got.Results {
			require.Equal(t, want.Results[index].ID, result.ID)
			require.Equal(t, want.Results[index].Score, result.Score)
			require.Equal(t, 0.2, result.RerankScore.Value)
		}
	}
}

// A model that answers with an order only has scored nothing: its order is used, and no
// score is shown as its verdict.
func TestOrderWithoutScoresIsNoVerdict(t *testing.T) {
	service := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 2, nil)
	t.Cleanup(func() { _ = service.Close() })
	service.SetReranker(NewLLMReranker(&LLMRerankerConfig{Enabled: true, Timeout: time.Second, MaxCandidates: 3},
		func(context.Context, string) (string, error) { return `{"order":[1,0]}`, nil }))
	results, err := service.RerankCandidates(t.Context(), "query", []RerankCandidate{{ID: "a", Content: "a", Score: 0.9}, {ID: "b", Content: "b", Score: 0.3}}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"b", "a"}, rerankResultIDs(results))
	for _, result := range results {
		require.False(t, result.Scored)
		require.True(t, result.Placed)
		require.Equal(t, result.BiScore, result.FinalScore)
	}
}

// A candidate without text is not given to the reranker, so it has no verdict.
func TestCandidateWithoutTextHasNoVerdict(t *testing.T) {
	service := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 2, nil)
	t.Cleanup(func() { _ = service.Close() })
	service.SetReranker(minimumPathReranker{score: 0.2})
	results, err := service.RerankCandidates(t.Context(), "query", []RerankCandidate{{ID: "empty", Score: 0.9}, {ID: "text", Content: "text", Score: 0.3}}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"text", "empty"}, rerankResultIDs(results))
	require.True(t, results[0].Scored)
	require.Equal(t, 0.2, results[0].CrossScore)
	require.False(t, results[1].Scored || results[1].Placed)
	require.Equal(t, 0.9, results[1].FinalScore)
}

// A long question is searched in chunks: a hit shows the best score the reranker gave it for
// any of them, while score and rrf_score are those of the fusion of the chunks.
func TestChunkedSearchShowsTheBestRerankScore(t *testing.T) {
	verdicts := map[string]map[string]float64{"one": {"a": 0.4, "b": 0.7}, "two": {"a": 0.9}}
	ask := func(_ context.Context, chunk string, _ []float32, _ *SearchOptions) (*SearchResponse, error) {
		response := &SearchResponse{SearchMethod: "rrf_hybrid+rerank", rerankApplied: true}
		for _, id := range []string{"a", "b", "c"} {
			result := SearchResult{ID: id, NodeID: storage.NodeID(id), Score: 0.1}
			if verdict, scored := verdicts[chunk][id]; scored {
				result.Score, result.RerankScore = verdict, RerankScore{Value: verdict, Given: true}
			}
			response.Results = append(response.Results, result)
		}
		return response, nil
	}
	response, err := SearchTextChunksWithErrorPolicy(t.Context(), "one two", &SearchOptions{Limit: 5, RerankEnabled: true},
		func(context.Context, string) ([]string, error) { return []string{"one", "two"}, nil },
		func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }, ask, ChunkedSearchErrorPolicy{})
	require.NoError(t, err)
	require.Len(t, response.Results, 3)
	best := map[string]RerankScore{"a": {Value: 0.9, Given: true}, "b": {Value: 0.7, Given: true}}
	for _, result := range response.Results {
		require.Equal(t, result.RRFScore, result.Score)
		require.Less(t, result.Score, 0.05)
		require.Equal(t, best[result.ID], result.RerankScore)
	}
}
