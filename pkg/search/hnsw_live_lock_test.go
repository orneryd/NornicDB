package search

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func liveGraphFixture(t *testing.T) (*Service, *HNSWIndex, *storage.Node) {
	t.Helper()
	s := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 2, nil)
	node := &storage.Node{ID: "seed", ChunkEmbeddings: [][]float32{{0, 1}}}
	require.NoError(t, s.IndexNode(node))
	graph := NewHNSWIndex(2, DefaultHNSWConfig())
	graph.SetVectorLookup(s.getVectorLookup())
	require.NoError(t, graph.Add("seed", node.ChunkEmbeddings[0]))
	s.publishVectorServing(func() {
		s.hnswMu.Lock()
		s.hnswIndex = graph
		s.hnswMu.Unlock()
	}, true)
	return s, graph, node
}

func TestPublishedGraphMutationDoesNotBlockMetadata(t *testing.T) {
	for _, phase := range []string{"search", "replacement", "insertion"} {
		t.Run(phase, func(t *testing.T) {
			s, graph, node := liveGraphFixture(t)
			seed := node.ChunkEmbeddings[0]
			lookup := s.getVectorLookup()

			// Park an actual search in the graph, then wait for the writer to
			// queue behind it. Neither operation should exclude metadata readers.
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			graph.SetVectorLookup(func(key string) ([]float32, bool) {
				once.Do(func() {
					close(entered)
					<-release
				})
				return lookup(key)
			})
			read, write := make(chan error, 1), make(chan error, 1)
			var workers sync.WaitGroup
			unblock := sync.OnceFunc(func() { close(release) })
			defer func() {
				unblock()
				workers.Wait()
			}()
			if phase != "insertion" {
				workers.Go(func() {
					_, err := graph.Search(context.Background(), seed, 1, -1)
					read <- err
				})
				awaitHeld(t, "graph lookup", entered, read)

			}
			next := []float32{1, 0}
			workers.Go(func() {
				write <- s.IndexNode(&storage.Node{ID: "new", ChunkEmbeddings: [][]float32{next, {-1, 0}}})
			})

			waiting := func(lock *sync.RWMutex) bool {
				if !lock.TryRLock() {
					return true
				}
				lock.RUnlock()
				return false
			}
			if phase == "insertion" {
				awaitHeld(t, "graph insert", entered, write)
			} else {
				deadline := time.Now().Add(catchUpPrompt)
				for !waiting(&graph.walks) {
					if time.Now().After(deadline) {
						t.Fatal("writer never queued for the graph")
					}
					runtime.Gosched()
				}
			}
			require.False(t, waiting(&s.indexMu), "graph writer blocked unrelated metadata readers")
			current := graph
			if phase == "replacement" {
				current = NewHNSWIndex(2, DefaultHNSWConfig())
				require.NoError(t, current.Add("seed", seed))
				s.indexMu.Lock()
				s.publishVectorServing(func() {
					s.hnswMu.Lock()
					s.hnswIndex = current
					s.hnswMu.Unlock()
				}, false)
				s.indexMu.Unlock()
			}
			unblock()
			if phase != "insertion" {
				require.NoError(t, awaitEvent(t, "graph walk", read))
			}
			require.NoError(t, awaitEvent(t, "vector insert", write))
			if phase == "replacement" {
				require.Equal(t, 1, graph.Size())
			}
			require.Equal(t, 3, current.Size())
			hits, err := current.Search(context.Background(), next, 1, -1)
			require.NoError(t, err)
			require.Len(t, hits, 1)
			require.Equal(t, "new", hits[0].ID)
		})
	}
}

func TestPublishedGraphUnchangedRefreshAvoidsWalk(t *testing.T) {
	s, graph, node := liveGraphFixture(t)
	graph.walks.RLock()
	release := sync.OnceFunc(graph.walks.RUnlock)
	var workers sync.WaitGroup
	defer func() { release(); workers.Wait() }()
	node.Labels = []string{"updated"}
	done := make(chan error, 1)
	workers.Go(func() { done <- s.IndexNode(node) })
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(catchUpPrompt):
		t.Fatal("unchanged vectors should not queue behind a graph walk")
	}
	s.indexMu.RLock()
	labels := s.nodeLabels["seed"]
	s.indexMu.RUnlock()
	require.Equal(t, node.Labels, labels)
}
