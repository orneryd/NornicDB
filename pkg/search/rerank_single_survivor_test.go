package search

import (
	"context"
	"math"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// keepOneReranker returns only the candidate whose text holds keep, as a
// reranker with a minimum score or top K filters the others out.
type keepOneReranker struct{ keep string }

func (keepOneReranker) Name() string                     { return "keep-one" }
func (keepOneReranker) Enabled() bool                    { return true }
func (keepOneReranker) IsAvailable(context.Context) bool { return true }
func (r keepOneReranker) Rerank(_ context.Context, _ string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	for index, candidate := range candidates {
		if strings.Contains(candidate.Content, r.keep) {
			return []RerankAnswer{{ID: candidate.ID, OriginalRank: index + 1, Verdict: RerankScored(0.8)}}, nil
		}
	}
	return nil, nil
}

// One score left of several candidates is the reranker's filtering, kept;
// one candidate's one score is used, too; no score is a failed provider batch. A
// candidate's header longer than the budget is cut to it.
func TestRerankSingleSurvivorAndHeaderBudget(t *testing.T) {
	ctx := context.Background()
	engine := relationshipTestEngine(t)
	svc := startRelationshipService(t, engine, nil, nil)
	svc.SetReranker(keepOneReranker{keep: "bridge"})
	opts := DefaultSearchOptions()
	pool := func() []*graphCandidate {
		return []*graphCandidate{
			{result: SearchResult{ID: "a", NodeID: "a"}},
			{result: SearchResult{ID: "r1", Relationship: &storage.Edge{ID: "r1", Type: "CITES"}}},
		}
	}
	ordered, outcome := mustRank(svc.graphPoolWith(ctx, "bridge", pool(), opts))
	require.Equal(t, rerankMethodApplied, outcome.Method)
	require.Equal(t, SearchFallbackNone, outcome.FallbackReason)
	require.Len(t, ordered, 2)
	require.Equal(t, "r1", ordered[0].result.ID)
	require.Equal(t, "a", ordered[1].result.ID)

	ordered, outcome = mustRank(svc.graphPoolWith(ctx, "bridge", pool()[1:], opts))
	require.Equal(t, rerankMethodApplied, outcome.Method)
	require.Equal(t, SearchFallbackNone, outcome.FallbackReason)
	require.Len(t, ordered, 1)
	require.Equal(t, 0.8, ordered[0].result.Score)
	require.Equal(t, 0.8, ordered[0].result.RerankScore.Value)

	svc.SetReranker(keepOneReranker{keep: "nothing at all"})
	ordered, outcome = mustRank(svc.graphPoolWith(ctx, "bridge", pool(), opts))
	require.Equal(t, rerankMethodOriginal, outcome.Method)
	require.Equal(t, SearchFallbackRerankFailed, outcome.FallbackReason)
	require.Len(t, ordered, 2)

	require.False(t, rerankScoresAlike(0, 0, 0))
	require.False(t, rerankScoresAlike(1, 0.5, 0.5))
	require.True(t, rerankScoresAlike(2, 0.5, 0.5))
	require.False(t, rerankScoresAlike(2, .12345678, .17345678), "0.05 apart with more digits")
	require.False(t, rerankScoresAlike(2, 1e7, 1e7+.4), "large scores apart")
	require.True(t, rerankScoresAlike(2, 1e40, 1e40), "equal scores that no float32 holds")
	require.False(t, rerankScoresAlike(2, -math.MaxFloat64, math.MaxFloat64))
	for hundredths := -200; hundredths < 200; hundredths++ {
		lowest := float64(hundredths) / 100
		require.False(t, rerankScoresAlike(2, lowest, float64(hundredths+5)/100), "0.05 above %v", lowest)
		require.True(t, rerankScoresAlike(2, lowest, float64(hundredths*10+49)/1000), "0.049 above %v", lowest)
	}

	titled := &storage.Node{ID: "t", Properties: map[string]any{"title": strings.Repeat("т", 100), "content": "body text"}}
	content := mustRead(svc.rerankCandidateContent(t.Context(), titled, rrfResult{ID: "t"}, "body", 5))
	require.LessOrEqual(t, utf8.RuneCountInString(content), 5)
}
