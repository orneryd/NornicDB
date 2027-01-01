package search

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// alikeReranker scores later candidates a little better, all within the range in which the
// order of the search is kept.
func alikeReranker(candidates []RerankCandidate) ([]RerankAnswer, error) {
	results := make([]RerankAnswer, len(candidates))
	for rank := range candidates {
		at := len(candidates) - 1 - rank
		score := 0.5 + 0.04*float64(at)/float64(len(candidates))
		results[rank] = RerankAnswer{ID: candidates[at].ID, OriginalRank: at + 1, Verdict: RerankScored(score)}
	}
	return results, nil
}

// Windows whose scores are alike keep the order of the search in both ranked modes, however
// deep a search went for them: also when a deeper one builds an earlier window again.
func TestPagesKeepTheOrderOfScoresAlike(t *testing.T) {
	const documents = 24
	for _, mode := range []SearchContinuationMode{SearchContinuationRanked, SearchContinuationRankedThenID} {
		t.Run(string(mode), func(t *testing.T) {
			service := newHybridRerankBudgetService(t, documents)
			service.SetSearchResultCachePolicy(0, 0)
			service.SetReranker(&scriptedWindowReranker{script: alikeReranker})
			embedding := []float32{1, 0}
			options := DefaultSearchOptions()
			options.Limit, options.RerankEnabled, options.RerankTopK, options.MinRRFScore = documents, true, 8, 0
			want := continuationFusedIDs(t, service, options, embedding)
			require.Len(t, want, documents)

			options.Limit = 8 // the first search goes no deeper than one window
			request := SearchContinuationRequest{Owner: "alike", Database: "nornic", Mode: mode, N: 3}
			page, err := service.SearchTextContinuation(context.Background(), "library transcript", options, request, nil,
				func(context.Context, string) ([]float32, error) { return embedding, nil }, service.Search, ChunkedSearchErrorPolicy{})
			require.NoError(t, err)
			var got []string
			for {
				got = append(got, continuationResultIDs(page.Results)...)
				assert.Equal(t, SearchFallbackRerankScoresFlat, page.FallbackReason)
				assert.Equal(t, "rrf_hybrid", page.SearchMethod)
				if !page.HasMore {
					break
				}
				request.QID = page.QID
				page, err = service.SearchTextContinuation(context.Background(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
				require.NoError(t, err)
			}
			assert.Equal(t, want, got)
		})
	}
}
