package search

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const (
	longNode       = storage.NodeID("nornic:long")
	longNodeChunks = 3000
)

// chunkVectors are count unit vectors spread over the part of a circle that starts at from.
func chunkVectors(from float64, count int) [][]float32 {
	vectors := make([][]float32, count)
	for i := range vectors {
		angle := from + float64(i)/float64(count)
		vectors[i] = []float32{float32(math.Cos(angle)), float32(math.Sin(angle))}
	}
	return vectors
}

// longNodeFixture is a service whose published graph holds "nornic:seed". It reads vectors through a gate that parks
// the first reader once it is armed, and counts every read.
type longNodeFixture struct {
	*Service
	engine          storage.Engine
	graph           *HNSWIndex
	reads           atomic.Int64
	armed           atomic.Bool
	parked, resumed chan struct{}
	resume          func()
}

func newLongNodeFixture(t *testing.T) *longNodeFixture {
	t.Helper()
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	f := &longNodeFixture{Service: NewService(engine, 2, nil), engine: engine, parked: make(chan struct{}), resumed: make(chan struct{})}
	f.resume = sync.OnceFunc(func() { close(f.resumed) })
	t.Cleanup(func() { _ = f.Close() })
	t.Cleanup(f.resume)
	lookup := f.getVectorLookup()
	f.graph = NewHNSWIndex(2, DefaultHNSWConfig())
	f.graph.SetVectorLookup(func(key string) ([]float32, bool) {
		f.reads.Add(1)
		if f.armed.CompareAndSwap(true, false) {
			close(f.parked)
			<-f.resumed
		}
		return lookup(key)
	})
	f.publishVectorServing(func() {
		f.hnswMu.Lock()
		f.hnswIndex = f.graph
		f.hnswMu.Unlock()
	}, true)
	f.store(t, "nornic:seed", "seed text", chunkVectors(3, 1))
	require.NoError(t, f.RefreshNode(t.Context(), "nornic:seed"))
	require.Equal(t, 1, f.graph.Size())
	return f
}

// store creates or changes a stored node; the caller refreshes it.
func (f *longNodeFixture) store(t *testing.T, id storage.NodeID, text string, chunks [][]float32) {
	t.Helper()
	node := &storage.Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"content": text}, ChunkEmbeddings: chunks}
	if _, err := f.engine.GetNode(t.Context(), id); err == nil {
		require.NoError(t, f.engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
		return
	}
	_, err := f.engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
}

// refreshLongNode starts the refresh of the long node and returns once its first vector is on its way into the graph.
func (f *longNodeFixture) refreshLongNode(t *testing.T) <-chan error {
	t.Helper()
	f.armed.Store(true)
	done := make(chan error, 1)
	go func() { done <- f.RefreshNode(t.Context(), longNode) }()
	awaitHeld(t, "the first vector's way into the graph", f.parked, done)
	return done
}

// Searches and writes of other clients, and a change or a deletion of the long node itself, get in between the vectors
// of a long node: they are done before half of its vectors are in the graph.
func TestOthersGetInBetweenTheVectorsOfALongNode(t *testing.T) {
	others := map[string]struct {
		run  func(t *testing.T, f *longNodeFixture) error
		size int // vectors in the graph at the end
	}{
		"a vector search": {size: 1 + longNodeChunks, run: func(t *testing.T, f *longNodeFixture) error {
			_, err := f.graph.Search(t.Context(), []float32{1, 0}, 5, -1)
			return err
		}},
		"a write with a vector": {size: 2 + longNodeChunks, run: func(t *testing.T, f *longNodeFixture) error {
			return f.RefreshNode(t.Context(), "nornic:other")
		}},
		"a change of the long node": {size: 1 + 10, run: func(t *testing.T, f *longNodeFixture) error {
			f.store(t, longNode, "a short text", chunkVectors(0, 10))
			return f.RefreshNode(t.Context(), longNode)
		}},
		"a deletion of the long node": {size: 1, run: func(t *testing.T, f *longNodeFixture) error {
			if err := f.engine.DeleteNode(t.Context(), longNode); err != nil {
				return err
			}
			return f.RefreshNode(t.Context(), longNode)
		}},
	}
	for _, history := range []string{"new", "embedded again"} {
		fixture := func(t *testing.T) *longNodeFixture {
			f := newLongNodeFixture(t)
			if history == "embedded again" {
				f.store(t, longNode, "first text", chunkVectors(1, 20))
				require.NoError(t, f.RefreshNode(t.Context(), longNode))
			}
			f.store(t, "nornic:other", "other text", chunkVectors(3, 1))
			f.store(t, longNode, "long text", chunkVectors(0, longNodeChunks))
			return f
		}
		// The work, in vectors read, when nobody interferes.
		alone := fixture(t)
		before := alone.reads.Load()
		require.NoError(t, alone.RefreshNode(t.Context(), longNode))
		work := alone.reads.Load() - before
		require.Greater(t, work, int64(longNodeChunks))
		for name, other := range others {
			t.Run(name+", long node "+history, func(t *testing.T) {
				f := fixture(t)
				before := f.reads.Load()
				long := f.refreshLongNode(t)
				started, finished := make(chan struct{}), make(chan error, 1)
				var readsUntilDone int64
				go func() {
					close(started)
					err := other.run(t, f)
					readsUntilDone = f.reads.Load() - before
					finished <- err
				}()
				<-started
				f.resume()
				require.NoError(t, awaitEvent(t, name, finished))
				require.NoError(t, awaitEvent(t, "the refresh of the long node", long))
				require.Equal(t, other.size, f.graph.Size())
				require.Less(t, readsUntilDone, work/2, "%s waited for the vectors of the long node", name)
			})
		}
	}
}

// Every commit refreshes the nodes it changed. While the vectors of a long node go into the graph, the refresh of a node
// without a vector, or with unchanged ones, waits for none of them, whatever the identity of the node.
func TestRefreshWithoutNewVectorsDoesNotWaitForALongNode(t *testing.T) {
	f := newLongNodeFixture(t)
	const others = 4 * 64 // at least one shares each mutation lane
	for i := range others {
		id := storage.NodeID(fmt.Sprintf("nornic:key%d", i))
		f.store(t, id, "first", nil)
		require.NoError(t, f.RefreshNode(t.Context(), id))
	}
	f.store(t, longNode, "long text", chunkVectors(0, 50))
	long := f.refreshLongNode(t)
	refreshed := make(chan error, 1)
	go func() {
		for i := range others {
			id := storage.NodeID(fmt.Sprintf("nornic:key%d", i))
			f.store(t, id, "second", nil)
			if err := f.RefreshNode(t.Context(), id); err != nil {
				refreshed <- err
				return
			}
		}
		f.store(t, "nornic:seed", "changed text, same vector", chunkVectors(3, 1))
		refreshed <- f.RefreshNode(t.Context(), "nornic:seed")
	}()
	require.NoError(t, awaitEvent(t, "the refreshes beside the held vector", refreshed))
	select {
	case err := <-long:
		t.Fatalf("the long node ended while its vector was held: %v", err)
	default:
	}
	f.resume()
	require.NoError(t, awaitEvent(t, "the refresh of the long node", long))
	require.Equal(t, 51, f.graph.Size())
}
