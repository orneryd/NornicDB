package search

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A search whose caller uses only the first hits reads no node behind them, and finds
// and ranks these hits as if it had read them all.
func TestSearchReadsNoHitBehindThePage(t *testing.T) {
	vector := []float32{1, 0}
	for name, one := range map[string]struct {
		query     string
		embedding []float32
		change    func(*SearchOptions)
		all       bool // of the hits are read
	}{
		"keyword":         {query: "common"},
		"one label":       {query: "common", change: func(o *SearchOptions) { o.Types = []string{"article"} }},
		"property filter": {query: "common", change: func(o *SearchOptions) { o.Filters = map[string][]string{"group": {"1", "2"}} }},
		"question's vector without vectors in the store": {query: "common", embedding: vector},
		"the smallest score cuts hits":                   {query: "common", embedding: vector, change: func(o *SearchOptions) { o.MinRRFScore = 0.012 }, all: true},
	} {
		for form, read := range map[string]HitNodeRead{"whole": HitNodeWhole, "named properties": HitNodeProperties, "number or score": HitNodeIdentity} {
			t.Run(name+", "+form, func(t *testing.T) {
				service, spy := newHitReadService(t)
				run := func(page int) *SearchResponse {
					spy.reset()
					response, err := service.Search(t.Context(), one.query, one.embedding, hitReadOptions(func(o *SearchOptions) {
						o.HitNodes, o.HitProperties, o.HitPage = read, []string{"title"}, page
						if one.change != nil {
							one.change(o)
						}
					}))
					require.NoError(t, err)
					return response
				}
				complete := run(0)
				require.Greater(t, len(complete.Results), 7)
				page := run(7)
				require.Equal(t, rankedHits(complete)[:7], rankedHits(page)[:7])
				for index, node := range materialized(t, page)[:7] {
					want := materialized(t, complete)[index]
					require.Equal(t, []any{want.ID, want.Labels, want.Properties}, []any{node.ID, node.Labels, node.Properties})
				}
				require.Equal(t, complete.FallbackReason, page.FallbackReason)
				require.Equal(t, complete.TotalCandidates, page.TotalCandidates)
				if one.all {
					require.Equal(t, SearchFallbackMinRRFScore, page.FallbackReason)
					require.Len(t, page.Results, len(complete.Results))
					return
				}
				require.Len(t, page.Results, 7)
				hits := spy.whole
				if read != HitNodeWhole && len(spy.selections) > 0 {
					hits += len(spy.selections[len(spy.selections)-1].IDs)
				}
				if name != "property filter" || read != HitNodeIdentity { // its filter has read them
					require.Equal(t, 7, hits)
				}
				require.Len(t, run(0).Results, len(complete.Results), "the cache keeps both")
			})
		}
	}
	t.Run("a hit that is gone leaves its place to the next", func(t *testing.T) {
		service, spy := newHitReadService(t)
		complete, err := service.Search(t.Context(), "common", nil, hitReadOptions(nil))
		require.NoError(t, err)
		for _, gone := range []int{1, 4, 7} {
			require.NoError(t, spy.DeleteNode(t.Context(), complete.Results[gone].NodeID))
		}
		page, err := service.Search(t.Context(), "common", nil, hitReadOptions(func(o *SearchOptions) { o.HitPage = 7 }))
		require.NoError(t, err)
		var want, got []storage.NodeID
		for _, index := range []int{0, 2, 3, 5, 6, 8, 9} {
			want = append(want, complete.Results[index].NodeID)
		}
		for index, result := range page.Results {
			got = append(got, result.NodeID)
			require.Equal(t, index+1, result.BM25Rank)
		}
		require.Equal(t, want, got)
	})
	t.Run("a question of several chunks takes the page after the fusion", func(t *testing.T) {
		service, _ := newHitReadService(t)
		run := func(page int) *SearchResponse {
			response, err := SearchTextChunks(t.Context(), "common other", hitReadOptions(func(o *SearchOptions) { o.HitPage = page }),
				func(context.Context, string) ([]string, error) { return []string{"common", "other"}, nil },
				func(context.Context, string) ([]float32, error) { return vector, nil }, service.Search)
			require.NoError(t, err)
			return response
		}
		require.Equal(t, rankedHits(run(0))[:3], rankedHits(run(3)))
	})
}

func TestScoredPage(t *testing.T) {
	scores := []float64{3, 2, 2, 1}
	score := func(index int) float64 { return scores[index] }
	require.Equal(t, 2, ScoredPage(2, 4, score))
	require.Equal(t, 4, ScoredPage(4, 4, score))
	require.Equal(t, 4, ScoredPage(9, 4, score))
	scores[3] = 2.5
	require.Equal(t, 4, ScoredPage(2, 4, score), "the best hits are not the first ones")
}
