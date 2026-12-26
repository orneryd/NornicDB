package search

import (
	"math"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/pkg/gpu"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// The number of hits a request asks for is an upper bound: an approximate search
// allocates for the hits there are, and a number whose multiple does not fit an
// int is as wide as the widest one, not as narrow as the smallest.
func TestLargeLimitAllocatesForTheHitsThereAre(t *testing.T) {
	clusterIndex := gpu.NewClusterIndex(nil, gpu.DefaultEmbeddingIndexConfig(2), &gpu.KMeansConfig{NumClusters: 1, MaxIterations: 5, Tolerance: 0.001, InitMethod: "kmeans++"})
	graph := NewHNSWIndex(2, DefaultHNSWConfig())
	for i, vector := range [][]float32{{1, 0}, {0, 1}, {0.9, 0.1}} {
		require.NoError(t, clusterIndex.Add(strconv.Itoa(i), vector))
		require.NoError(t, graph.Add(strconv.Itoa(i), vector))
	}
	require.NoError(t, clusterIndex.Cluster())
	overlay := newANNMutationOverlay()
	overlay.Add("fresh", []float32{1, 0})
	for name, generator := range map[string]CandidateGenerator{
		"IVF-HNSW":               NewIVFHNSWCandidateGen(clusterIndex, func(int) *HNSWIndex { return graph }, 1),
		"IVF-PQ with an overlay": NewIVFPQCandidateGenWithOverlay(&IVFPQIndex{}, 1, overlay),
	} {
		t.Run(name, func(t *testing.T) {
			allocated := func(k int) uint64 {
				least := uint64(math.MaxUint64)
				for range 4 {
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					hits, err := generator.SearchCandidates(t.Context(), []float32{1, 0}, k, -1)
					runtime.ReadMemStats(&after)
					require.NoError(t, err)
					require.NotEmpty(t, hits)
					least = min(least, after.TotalAlloc-before.TotalAlloc)
				}
				return least
			}
			small, large := allocated(1000), allocated(1_000_000)
			t.Logf("%d and %d bytes", small, large)
			require.LessOrEqual(t, large, small+1024)
			allocated(math.MaxInt)
		})
	}
	hits, cut, err := (&VectorSearchPipeline{exactScorer: &IdentityExactScorer{}}).scoreNodes(t.Context(), []float32{1, 0}, []Candidate{{ID: "a", Score: 1}, {ID: "b", Score: 0.5}}, math.MaxInt, -1, 0)
	require.NoError(t, err)
	require.False(t, cut)
	require.Len(t, hits, 2)
	node := &storage.Node{ID: "n", Labels: []string{"Doc"}, Properties: map[string]interface{}{"title": "one two"}}
	require.Contains(t, new(Service).boundedNodeSearchableText(node, "absent", math.MaxInt), "one two")
	for _, limit := range []int{math.MaxInt, 1 << 62} { // three times the second is negative
		require.Equal(t, maxChunkCandidateLimit, chunkCandidateLimit(limit))
	}
	require.Equal(t, 99, chunkCandidateLimit(33))
	require.Equal(t, math.MaxInt, new(HNSWCandidateGen).preferredCandidateDepth(math.MaxInt, math.MaxInt))
	require.Equal(t, 400, new(HNSWCandidateGen).preferredCandidateDepth(100, 5000))
	require.Equal(t, math.MaxInt, VectorQuerySpec{Limit: 2, Offset: math.MaxInt}.end())
}
