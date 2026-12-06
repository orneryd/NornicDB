package search

import (
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

// rescoreExperiment reuses the existing paired storage fixture. The independent
// reference uses original seeded vectors, not the production scorer's values.
func rescoreExperiment(tb testing.TB, count, dims int) (*VectorIndex, *VectorFileStore, []Candidate, []float32, []ScoredCandidate) {
	tb.Helper()
	memory, file, ids, candidates := benchmarkVectorStores(tb, count, dims)
	query := benchmarkStorageVector(dims, 123456)
	expected := make([]ScoredCandidate, count)
	for i, id := range ids {
		v := benchmarkStorageVector(dims, int64(i+1))
		var dot, aa, bb float64
		for j, x := range v {
			y := float64(query[j])
			dot += float64(x) * y
			aa += float64(x) * float64(x)
			bb += y * y
		}
		expected[i] = ScoredCandidate{ID: id, Score: dot / math.Sqrt(aa*bb)}
	}
	sort.Slice(expected, func(i, j int) bool { return expected[i].Score > expected[j].Score })
	return memory, file, candidates, query, expected
}

func checkRescoreExperiment(tb testing.TB, got, want []ScoredCandidate) {
	tb.Helper()
	require.Len(tb, got, len(want))
	// The production score is float32 SIMD cosine. Adjacent float64 oracle
	// scores can reverse within rounding noise; assert identity-set equality,
	// each independent score and monotonic returned float32 scores instead.
	expected := make(map[string]float64, len(want))
	for _, v := range want {
		expected[v.ID] = v.Score
	}
	for i, v := range got {
		score, ok := expected[v.ID]
		require.True(tb, ok, "unexpected or repeated ID %s", v.ID)
		require.InDelta(tb, score, v.Score, 1e-5)
		delete(expected, v.ID)
		if i > 0 {
			require.GreaterOrEqual(tb, got[i-1].Score, v.Score)
		}
	}
	require.Empty(tb, expected)
}

func TestCandidateRescoreExperimentReference(t *testing.T) {
	for _, dims := range []int{128, 1024} {
		memory, file, pool, query, want := rescoreExperiment(t, 32, dims)
		for _, getter := range []VectorGetter{memory, file} {
			scorer := NewCPUExactScorer(getter)
			got, err := scorer.ScoreCandidates(t.Context(), query, pool)
			require.NoError(t, err)
			checkRescoreExperiment(t, got, want)
			pipeline := NewVectorSearchPipeline(reportingGenerator{candidates: pool}, scorer)
			got, err = pipeline.Search(t.Context(), query, 10, -1)
			require.NoError(t, err)
			checkRescoreExperiment(t, got, want[:10])
		}
	}
}

// File-read configurations are measured serially after independent score checks.
func BenchmarkFileSIMDScorerExperiment(b *testing.B) {
	for _, count := range []int{32, 4096} {
		for _, dims := range []int{128, 1024} {
			for _, unmapped := range []bool{false, true} {
				b.Run(fmt.Sprintf("pool=%d/dims=%d/unmapped=%v", count, dims, unmapped), func(b *testing.B) {
					_, file, pool, query, want := rescoreExperiment(b, count, dims)
					if unmapped {
						file.mapFile = func(*os.File, int) ([]byte, func() error, error) {
							return nil, nil, errors.New("experiment: force ReadAt")
						}
					}
					scorer := NewCPUExactScorer(file)
					pipeline := NewVectorSearchPipeline(reportingGenerator{candidates: pool}, scorer)
					for _, stage := range []string{"scorer", "pipeline"} {
						b.Run(stage, func(b *testing.B) {
							run := func() ([]ScoredCandidate, error) {
								if stage == "scorer" {
									return scorer.ScoreCandidates(b.Context(), query, pool)
								}
								return pipeline.Search(b.Context(), query, 10, -1)
							}
							expected := want
							if stage == "pipeline" {
								expected = want[:10]
							}
							got, err := run()
							require.NoError(b, err)
							checkRescoreExperiment(b, got, expected)
							if unmapped {
								require.Nil(b, file.queryReadMap)
							} else if vectorFileMappingSupported {
								require.NotNil(b, file.queryReadMap)
							}
							b.ReportAllocs()
							b.ResetTimer()
							for i := 0; i < b.N; i++ {
								got, err = run()
								if err != nil || len(got) != len(expected) {
									b.Fatalf("invalid result %d: %v", len(got), err)
								}
							}
						})
					}
				})
			}
		}
	}
}
