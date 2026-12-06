package search

import (
	"fmt"
	"math"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// exactQueryExperiment uses the canonical service/storage fixture. The independent
// float64 oracle deliberately does not call production scoring or selection code.
func exactQueryExperiment(tb testing.TB, count, dimensions int) (*Service, [][]float32, [][]VectorQueryHit) {
	tb.Helper()
	svc, engine := newVectorService(tb, dimensions, "exact-experiment")
	vectors := make([][]float32, count)
	for i := range vectors {
		vectors[i] = benchmarkStorageVector(dimensions, int64(i+1))
		indexVectorNodes(tb, svc, engine, pointNode(fmt.Sprintf("point-%06d", i), vectors[i], nil))
	}
	queries := make([][]float32, 8)
	expected := make([][]VectorQueryHit, len(queries))
	for q := range queries {
		queries[q] = benchmarkStorageVector(dimensions, int64(count+q+100))
		scores := make([]VectorQueryHit, count)
		for i, v := range vectors {
			var dot, aa, bb float64
			for d, x := range v {
				y := float64(queries[q][d])
				dot += float64(x) * y
				aa += float64(x) * float64(x)
				bb += y * y
			}
			scores[i] = VectorQueryHit{ID: fmt.Sprintf("point-%06d", i), Score: dot / math.Sqrt(aa*bb)}
		}
		sort.Slice(scores, func(i, j int) bool { return scores[i].Score > scores[j].Score })
		expected[q] = scores[:min(10, count)]
	}
	return svc, queries, expected
}

func checkExactExperimentHits(tb testing.TB, got, want []VectorQueryHit) {
	tb.Helper()
	require.Len(tb, got, len(want))
	for i := range want {
		require.Equal(tb, want[i].ID, got[i].ID)
		require.InDelta(tb, want[i].Score, got[i].Score, 1e-5)
	}
}

func TestExactQueryExperimentReference(t *testing.T) {
	for _, dims := range []int{16, 128} {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			svc, queries, expected := exactQueryExperiment(t, 64, dims)
			spec := VectorQuerySpec{Label: "Point", Property: "default", Exact: true, Limit: 10, ScoreScale: VectorScoreSimilarity}
			for q, query := range queries {
				got, err := svc.VectorQueryNodes(t.Context(), query, spec)
				require.NoError(t, err)
				checkExactExperimentHits(t, got, expected[q])
			}
		})
	}
}

// BenchmarkExactQueryServiceSerial measures the public exact-query path rather
// than a scorer in isolation. Groups are sequential calls, NOT a batch API or
// fused matrix implementation. ns/op and B/op cover the whole group; query-level
// percentiles and queries/s make the group sizes comparable; divide B/op by the
// group size for B/query. Percentiles sample the first 4096 post-warmup calls.
func BenchmarkExactQueryServiceSerial(b *testing.B) {
	for _, count := range []int{1024, 4096} {
		for _, dims := range []int{128, 1024} {
			b.Run(fmt.Sprintf("nodes=%d/dims=%d", count, dims), func(b *testing.B) {
				svc, queries, expected := exactQueryExperiment(b, count, dims)
				spec := VectorQuerySpec{Label: "Point", Property: "default", Exact: true, Limit: 10, ScoreScale: VectorScoreSimilarity}
				for _, group := range []int{1, 8} {
					b.Run(fmt.Sprintf("group=%d", group), func(b *testing.B) {
						for q, query := range queries {
							got, err := svc.VectorQueryNodes(b.Context(), query, spec)
							require.NoError(b, err)
							checkExactExperimentHits(b, got, expected[q])
						}
						// Bounded sampling avoids an unbounded benchmark-side latency log.
						samples := make([]int64, 0, 4096)
						b.ReportAllocs()
						b.ResetTimer()
						for i := 0; i < b.N; i++ {
							for q := 0; q < group; q++ {
								queryIndex := (i*group + q) % len(queries)
								start := time.Now()
								got, err := svc.VectorQueryNodes(b.Context(), queries[queryIndex], spec)
								elapsed := time.Since(start).Nanoseconds()
								if err != nil || len(got) != 10 {
									b.Fatalf("invalid exact result: %d, %v", len(got), err)
								}
								if len(samples) < cap(samples) {
									samples = append(samples, elapsed)
								}
							}
						}
						b.StopTimer()
						sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
						for _, p := range []int{50, 95, 99} {
							b.ReportMetric(float64(samples[(len(samples)-1)*p/100]), fmt.Sprintf("p%d-ns/query", p))
						}
						b.ReportMetric(float64(b.N)*float64(group)/b.Elapsed().Seconds(), "queries/s")
						b.ReportMetric(float64(len(samples)), "latency-samples")
					})
				}
			})
		}
	}
}

func TestExactQueryBorrowedVectorsDoNotCopy(t *testing.T) {
	svc, _ := newVectorService(t, 128, "exact-borrow")
	for _, tc := range []struct {
		id    string
		value []float32
	}{
		{"raw", benchmarkStorageVector(128, 42)},
		{"unit", append([]float32{1}, make([]float32, 127)...)},
	} {
		t.Run(tc.id, func(t *testing.T) {
			require.NoError(t, svc.vectorIndex.Add(tc.id, tc.value))
			// Only the internal scoring path borrows. The owning accessor must still
			// detach its result, and replacing an entry must not mutate an old image.
			svc.mu.RLock()
			prior, ok := svc.getVectorForCypherLocked(tc.id)
			require.True(t, ok)
			allocs := testing.AllocsPerRun(20, func() {
				vec, found := svc.getVectorForCypherLocked(tc.id)
				if !found || len(vec) != 128 {
					t.Fatal("missing vector")
				}
			})
			svc.mu.RUnlock()
			require.Zero(t, allocs, "scoring a stored vector must not copy its payload")
			owned, ok := svc.getVectorForCypher(tc.id)
			require.True(t, ok)
			first := prior[0]
			owned[0] = first + 10
			require.Equal(t, first, prior[0], "owning reads must remain detached")
			replacement := append([]float32{0, 1}, make([]float32, 126)...)
			require.NoError(t, svc.vectorIndex.Add(tc.id, replacement))
			require.Equal(t, first, prior[0], "published vectors are immutable across replacement")
		})
	}
}
