package search

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"testing"

	mathvector "github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/stretchr/testify/require"
)

func TestFileScoringKernelPathParity(t *testing.T) {
	for _, dims := range []int{3, 128, 130, 1023, 1024} {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			_, mapped, _, candidates := benchmarkVectorStores(t, 64, dims)
			_, copied, _, _ := benchmarkVectorStores(t, 64, dims)
			copied.mapFile = func(*os.File, int) ([]byte, func() error, error) {
				return nil, nil, errors.New("test: force copied rows")
			}
			query := benchmarkStorageVector(dims, 90001)
			for _, store := range []*VectorFileStore{mapped, copied} {
				require.NoError(t, store.Add("self", query))
				require.NoError(t, store.Add("zero", make([]float32, dims)))
			}
			candidates = append(candidates, Candidate{ID: "self"}, Candidate{ID: "zero"}, Candidate{ID: "absent"})
			mappedScorer, copiedScorer := NewCPUExactScorer(mapped), NewCPUExactScorer(copied)
			var first, retained []ScoredCandidate
			for _, length := range []int{dims, dims - 1, 1, 0} {
				t.Run(fmt.Sprintf("query=%d", length), func(t *testing.T) {
					q := query[:length]
					want, err := mappedScorer.ScoreCandidates(t.Context(), q, candidates)
					require.NoError(t, err)
					got, err := copiedScorer.ScoreCandidates(t.Context(), q, candidates)
					require.NoError(t, err)
					require.Equal(t, want, got, "mapping availability must not change score bits or order")
					if length == 0 {
						require.Empty(t, want)
						return
					}
					require.Len(t, want, 66)
					normalized := mathvector.Normalize(q)
					seen := map[string]bool{}
					for i, hit := range want {
						require.False(t, seen[hit.ID])
						seen[hit.ID] = true
						stored, ok := mapped.GetVector(hit.ID)
						require.True(t, ok)
						other, ok := copied.GetVector(hit.ID)
						require.True(t, ok)
						require.Equal(t, stored, other)
						var reference float64
						for d := range normalized {
							reference += float64(normalized[d]) * float64(stored[d])
						}
						require.InDelta(t, reference, hit.Score, exactScoreSlack(length))
						if i > 0 {
							require.GreaterOrEqual(t, want[i-1].Score, hit.Score)
						}
					}
					require.False(t, seen["absent"])
					if length == dims {
						first = want
						retained = append([]ScoredCandidate(nil), want...)
					}
					// Public pipeline threshold/top-k consumers must receive the same values
					// as direct scoring, including short-query clamping and zero/self rows.
					for _, threshold := range []float64{-1, 0, .1, .7, 1} {
						expected := make([]ScoredCandidate, 0, len(want))
						for _, hit := range want {
							if hit.Score >= threshold {
								expected = append(expected, hit)
							}
						}
						sort.Slice(expected, func(i, j int) bool {
							if expected[i].Score == expected[j].Score {
								return expected[i].ID < expected[j].ID
							}
							return expected[i].Score > expected[j].Score
						})
						expected = expected[:min(10, len(expected))]
						for _, scorer := range []*CPUExactScorer{mappedScorer, copiedScorer} {
							p := NewVectorSearchPipeline(reportingGenerator{candidates: candidates}, scorer)
							page, err := p.Search(t.Context(), q, 10, threshold)
							require.NoError(t, err)
							require.Equal(t, expected, page)
						}
					}
				})
			}
			require.Equal(t, retained, first, "later scratch use must not mutate prior results")
			if vectorFileMappingSupported {
				require.NotNil(t, mapped.queryReadMap)
			}
			require.Nil(t, copied.queryReadMap)
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			_, err := copiedScorer.ScoreCandidates(canceled, query, candidates)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}
