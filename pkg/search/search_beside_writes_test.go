package search

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// besideWrites are nodes with the cosines 1, 0.6, 0.45 and 0.35 to one query, and many
// with less.
type besideWrites struct {
	svc   *Service
	spy   *indexedVectorReadSpy
	node  func(i int, cosine float64) *storage.Node
	query []float32
}

func newBesideWrites(t *testing.T, property, codes bool) besideWrites {
	b := besideWrites{query: towards(1, 1), node: func(i int, cosine float64) *storage.Node {
		node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%04d", i)), Labels: []string{"All"}}
		vec := randomVector(rand.New(rand.NewSource(int64(i))), exactFileDims) // a graph needs vectors that differ
		vec[0] = 0
		vec = scaled(vector.Normalize(vec), float32(math.Sqrt(1-cosine*cosine)))
		vec[0] = float32(cosine)
		if property {
			node.Properties = map[string]any{"vec": vec}
		} else {
			node.NamedEmbeddings = map[string][]float32{"vec": vec}
		}
		return node
	}}
	var nodes []*storage.Node
	for i := range exactBlock {
		cosine, ok := map[int]float64{0: 1, 1: .6, 2: .45, 4: .35}[i]
		if !ok {
			cosine = .3 * math.Sin(float64(i))
		}
		nodes = append(nodes, b.node(i, cosine))
	}
	b.svc, b.spy = newExactFileService(t, nodes...)
	if codes {
		makeCodesBySearching(t, b.svc)
	}
	return b
}

func (b besideWrites) mutate(t *testing.T, id string, change func()) {
	reserved := b.svc.ReserveNodeMutation(storage.NodeID(id))
	change()
	require.NoError(t, b.svc.RefreshNodeWithMutation(context.Background(), reserved))
}

func (b besideWrites) put(t *testing.T, i int, cosine float64) {
	node := b.node(i, cosine)
	b.mutate(t, string(node.ID), func() {
		require.NoError(t, b.spy.UpdateNode(context.Background(), storage.NodeUpdateRequest{After: node}))
	})
}

// Searches end while vectors are written without a pause, the best ones among them, and
// each answer is in order and has no node twice.
func TestSearchesEndBesideAWriterThatNeverStops(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_GPU_ENABLED", "false")
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "100000")
	for _, property := range []bool{false, true} {
		b := newBesideWrites(t, property, false)
		stop, ended := make(chan struct{}), make(chan struct{})
		var writes atomic.Int64
		go func() {
			defer close(ended)
			random := rand.New(rand.NewSource(3))
			for {
				select {
				case <-stop:
					return
				default:
					b.put(t, random.Intn(20), random.Float64())
					writes.Add(1)
				}
			}
		}()
		for i := range 300 {
			at, before := time.Now(), writes.Load()
			hits, err := b.svc.VectorQueryNodesWithOptions(t.Context(), b.query, VectorQuerySpec{Property: "vec", Limit: 10, Exact: i%2 == 0}, &SearchOptions{Where: func(_ context.Context, node *storage.Node) (bool, error) { return node.ID != "n0001", nil }})
			require.NoError(t, err)
			require.Len(t, hits, 10)
			require.True(t, slices.IsSortedFunc(hits, func(a, b VectorQueryHit) int { return cmp.Compare(b.Score, a.Score) }))
			require.Less(t, time.Since(at), 10*time.Second, "%d writes meanwhile", writes.Load()-before)
			seen := map[string]bool{}
			for _, hit := range hits {
				require.False(t, math.IsNaN(hit.Score) || seen[hit.ID], "%+v", hits)
				seen[hit.ID] = true
			}
		}
		close(stop)
		<-ended
		require.NotZero(t, writes.Load())
	}
}
