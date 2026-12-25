package search

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// betweenReads runs next once, before the next node or relationship is read, and
// after once, when it was read.
type betweenReads struct {
	storage.Engine
	next, after func()
}

func (e *betweenReads) wasRead() {
	if after := e.after; after != nil {
		e.after = nil
		after()
	}
}

func (e *betweenReads) run() {
	if next := e.next; next != nil {
		e.next = nil
		next()
	}
}

func (e *betweenReads) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	e.run()
	defer e.wasRead()
	return e.Engine.GetNode(ctx, id)
}

func (e *betweenReads) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	e.run()
	defer e.wasRead()
	return e.Engine.GetEdge(ctx, id)
}

// Storage reports a write while its writer brings it into the index. The writer's
// refresh still leaves the index with the write, and the report changes nothing more.
func TestRefreshIsNotOvertakenByTheReportOfItsWrite(t *testing.T) {
	store := newNamespacedMemoryEngine(t)
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := store.CreateNode(t.Context(), pointNode(string(id), []float32{0, 1, 0}, nil))
		require.NoError(t, err)
	}
	engine := &betweenReads{Engine: store}
	svc := ownVectorService(t, engine, 3)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	search := func() (ids []string) {
		hits, err := svc.VectorQueryNodes(t.Context(), []float32{1, 0, 0}, VectorQuerySpec{Property: "default", ScoreScale: VectorScoreSimilarity, Limit: 1, MinScore: ptrTo(0.9)})
		require.NoError(t, err)
		return propertyVectorQueryIDs(hits)
	}

	_, err := store.CreateNode(t.Context(), pointNode("new", []float32{1, 0, 0}, nil))
	require.NoError(t, err)
	var report NodeMutation
	engine.next = func() { report = svc.ReserveNodeMutation("new") }
	require.NoError(t, svc.RefreshNode(t.Context(), "new"))
	require.Nil(t, engine.next)
	require.Equal(t, []string{"new"}, search())
	require.False(t, report.mutation.retire(), "the report came after the read had begun, and stays with its owner")
	require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), report))
	require.Equal(t, []string{"new"}, search())
	require.Empty(t, svc.nodeMutations.pending)
	require.Empty(t, svc.mutationReservations.links)

	require.NoError(t, store.DeleteNode(t.Context(), "new"))
	engine.next = func() { report = svc.ReserveNodeMutation("new") }
	require.NoError(t, svc.RefreshNode(t.Context(), "new"))
	require.Empty(t, search())
	require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), report))
	require.Empty(t, search())
	require.Empty(t, svc.nodeMutations.pending)

	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"emb": []float32{1, 0, 0}}}))
	var edgeReport EdgeMutation
	engine.next = func() { edgeReport = svc.ReserveEdgeMutation("r") }
	require.NoError(t, svc.RefreshEdge(t.Context(), "r"))
	require.Nil(t, engine.next)
	edges, err := svc.VectorQueryRelationships(t.Context(), []float32{1, 0, 0}, RelationshipVectorQuerySpec{Type: "R", Property: "emb", Limit: 1})
	require.NoError(t, err)
	require.Len(t, edges, 1)
	require.NoError(t, svc.RefreshEdgeWithMutation(t.Context(), edgeReport))
	require.Empty(t, svc.edgeMutations.pending)
	require.Empty(t, svc.mutationReservations.links)
}

// A refresh has read a node or a relationship. Then a newer write is stored and
// reported, and a build or a clear ends, before the refresh gets to apply what it read.
// It reads again: the older state never comes back, and the refresh returns with the
// index at the newest state.
func TestRefreshAfterABuildOrClearReadsAgain(t *testing.T) {
	for name, replace := range map[string]func(svc *Service) error{
		"build": func(svc *Service) error { return svc.BuildIndexes(context.Background()) },
		"clear": func(svc *Service) error { return svc.ClearIndexes() },
	} {
		for _, deleted := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "/changed", true: "/deleted"}[deleted], func(t *testing.T) {
				store := newNamespacedMemoryEngine(t)
				for _, id := range []string{"a", "b"} {
					_, err := store.CreateNode(t.Context(), pointNode(id, []float32{0, 1, 0}, nil))
					require.NoError(t, err)
				}
				edge := func(vec ...float32) *storage.Edge {
					return &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"emb": vec}}
				}
				require.NoError(t, store.CreateEdge(t.Context(), edge(1, 0, 0)))
				engine := &betweenReads{Engine: store}
				svc := ownVectorService(t, engine, 3)
				require.NoError(t, svc.BuildIndexes(t.Context()))
				score := func(vec []float32) int {
					hits, err := svc.VectorQueryNodes(t.Context(), vec, VectorQuerySpec{Property: "default", ScoreScale: VectorScoreSimilarity, Limit: 1, MinScore: ptrTo(0.9)})
					require.NoError(t, err)
					return len(hits)
				}
				related := func(vec []float32) bool {
					svc.mu.RLock()
					defer svc.mu.RUnlock()
					return slices.Equal(svc.edgePropVector["r"]["emb"], vec)
				}
				first, second := []float32{1, 0, 0}, []float32{0, 0, 1}

				_, err := store.CreateNode(t.Context(), pointNode("new", first, nil))
				require.NoError(t, err)
				var report NodeMutation
				engine.after = func() {
					if deleted {
						require.NoError(t, store.DeleteNode(t.Context(), "new"))
					} else {
						require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: pointNode("new", second, nil)}))
					}
					report = svc.ReserveNodeMutation("new")
					require.NoError(t, replace(svc))
				}
				require.NoError(t, svc.RefreshNode(t.Context(), "new"))
				require.Nil(t, engine.after)
				check := func() {
					t.Helper()
					require.Zero(t, score(first), "the older state came back")
					require.Equal(t, map[bool]int{false: 1, true: 0}[deleted], score(second))
				}
				check()
				require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), report))
				check()
				require.Empty(t, svc.nodeMutations.pending)

				var edgeReport EdgeMutation
				engine.after = func() {
					if deleted {
						require.NoError(t, store.DeleteEdge(t.Context(), "r"))
					} else {
						require.NoError(t, store.UpdateEdge(t.Context(), storage.EdgeUpdateRequest{After: edge(second...)}))
					}
					edgeReport = svc.ReserveEdgeMutation("r")
					require.NoError(t, replace(svc))
				}
				require.NoError(t, svc.RefreshEdge(t.Context(), "r"))
				require.Nil(t, engine.after)
				require.False(t, related(first), "the older state came back")
				require.Equal(t, !deleted, related(second))
				require.NoError(t, svc.RefreshEdgeWithMutation(t.Context(), edgeReport))
				require.Equal(t, !deleted, related(second))
				require.Empty(t, svc.edgeMutations.pending)
			})
		}
	}
}

// Two refreshes of one node, or of one relationship, read and apply in another order than
// they were reserved, while it is deleted and that is reported. It never comes back.
func TestRefreshesThatReadInAnotherOrder(t *testing.T) {
	for _, overlap := range []bool{false, true} {
		t.Run(map[bool]string{false: "one read after the other", true: "overlapping reads"}[overlap], func(t *testing.T) {
			store := newNamespacedMemoryEngine(t)
			for _, id := range []string{"a", "b", "x"} {
				_, err := store.CreateNode(t.Context(), pointNode(id, []float32{1, 0, 0}, nil))
				require.NoError(t, err)
			}
			require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"emb": []float32{1, 0, 0}}}))
			engine := &betweenReads{Engine: store}
			svc := ownVectorService(t, engine, 3)
			require.NoError(t, svc.BuildIndexes(t.Context()))
			indexed := func() (node, edge bool) {
				svc.indexMu.RLock()
				defer svc.indexMu.RUnlock()
				svc.mu.RLock()
				defer svc.mu.RUnlock()
				return len(svc.nodeNamedVector["x"]) > 0, len(svc.edgePropVector["r"]) > 0
			}
			run := func(reserve func() func() error, remove func() error, alive func() bool) {
				var report func() error
				first, done := reserve(), make(chan error, 1)
				if overlap {
					// first begins to read. The second reserves, reads the live state and
					// is held. It is deleted, and first reads and applies that.
					started, proceed := make(chan struct{}), make(chan struct{})
					engine.next = func() { close(started); <-proceed }
					go func() { done <- first() }()
					<-started
					second := reserve()
					engine.after = func() {
						require.NoError(t, remove())
						report = reserve()
						close(proceed)
						require.NoError(t, <-done)
						require.False(t, alive())
					}
					require.NoError(t, second())
				} else {
					second := reserve()
					engine.after = func() {
						require.NoError(t, remove())
						report = reserve()
						require.NoError(t, first())
						require.False(t, alive())
					}
					require.NoError(t, second())
				}
				require.False(t, alive(), "the deleted one is back")
				require.NoError(t, report())
				require.False(t, alive())
			}
			run(func() func() error {
				mutation := svc.ReserveNodeMutation("x")
				return func() error { return svc.RefreshNodeWithMutation(context.Background(), mutation) }
			}, func() error { return store.DeleteNode(context.Background(), "x") }, func() bool { node, _ := indexed(); return node })
			require.Empty(t, svc.nodeMutations.pending)
			run(func() func() error {
				mutation := svc.ReserveEdgeMutation("r")
				return func() error { return svc.RefreshEdgeWithMutation(context.Background(), mutation) }
			}, func() error { return store.DeleteEdge(context.Background(), "r") }, func() bool { _, edge := indexed(); return edge })
			require.Empty(t, svc.edgeMutations.pending)
			require.Empty(t, svc.mutationReservations.links)
		})
	}
}

// The second read of a refresh fails. The error goes to the caller, the work to the
// owner of retries, who may start a build or a clear at once: no lock is held then.
func TestRefreshWhoseSecondReadFails(t *testing.T) {
	store := newNamespacedMemoryEngine(t)
	for _, id := range []string{"a", "b"} {
		_, err := store.CreateNode(t.Context(), pointNode(id, []float32{1, 0, 0}, nil))
		require.NoError(t, err)
	}
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"emb": []float32{1, 0, 0}}}))
	engine := &betweenReads{Engine: store}
	svc := ownVectorService(t, engine, 3)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	retried := 0
	svc.SetRefreshRetryOwner(func(work RefreshRetry, _ error) {
		retried++
		require.NoError(t, svc.ClearIndexes())
		work.Discard()
	})
	for kind, refresh := range map[string]func(context.Context) error{
		"node":         func(ctx context.Context) error { return svc.RefreshNode(ctx, "a") },
		"relationship": func(ctx context.Context) error { return svc.RefreshEdge(ctx, "r") },
	} {
		ctx, cancel := context.WithCancel(t.Context())
		engine.after = func() {
			require.NoError(t, svc.BuildIndexes(t.Context())) // so that it reads again
			engine.next = cancel
		}
		before := retried
		done := make(chan error, 1)
		go func() { done <- refresh(ctx) }()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled, kind)
		case <-time.After(20 * time.Second):
			t.Fatal(kind, ": the refresh waits for itself")
		}
		require.Equal(t, before+1, retried, kind)
	}
}

// The index refuses a vector. Whoever installs first, every caller who waits gets the
// refusal. For the reports of the same write it is final: the same is not tried again.
// Nothing stays reserved.
func TestRefusalIsToldToEveryCaller(t *testing.T) {
	store := newNamespacedMemoryEngine(t)
	_, err := store.CreateNode(t.Context(), pointNode("a", []float32{1, 0, 0}, nil))
	require.NoError(t, err)
	engine := &betweenReads{Engine: store}
	svc := ownVectorService(t, engine, 3)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	_, err = store.CreateNode(t.Context(), pointNode("wrong", []float32{1, 0, 0, 0}, nil))
	require.NoError(t, err)
	report, caller := svc.ReserveNodeMutation("wrong"), svc.reserveNode("wrong", true)
	engine.after = func() { // a caller has read; a report installs before it
		require.ErrorIs(t, svc.RefreshNodeWithMutation(t.Context(), svc.ReserveNodeMutation("wrong")), ErrDimensionMismatch)
	}
	require.ErrorIs(t, svc.RefreshNode(t.Context(), "wrong"), ErrDimensionMismatch)
	lane := svc.mutationLane("wrong")
	tried := lane.installed
	require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), report))
	require.Equal(t, tried, lane.installed, "a report tried the refused vector again")
	require.ErrorIs(t, svc.RefreshNodeWithMutation(t.Context(), caller), ErrDimensionMismatch)
	require.Empty(t, svc.nodeMutations.pending)
	require.Empty(t, svc.mutationReservations.links)
}

// Two refreshes of one node are handed to a running build, the newer one first, and the
// build refuses the node's vector for its memory budget. Both callers are answered, so
// nothing may stay reserved for them.
func TestRefusalByABuildLeavesNothingReserved(t *testing.T) {
	engine := newNodeSnapshotGateEngine(t)
	svc := buildWriteService(t, engine, "", "v2", &ServiceOptions{VectorMemoryMaxBytes: 24, VectorStorageMode: "memory"})
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	_, err := engine.CreateNode(t.Context(), buildWriteNode("nornic:a", "first", []float32{1, 0, 0}))
	require.NoError(t, err)
	built := startGatedBuild(t, engine, svc)
	_, err = engine.CreateNode(t.Context(), buildWriteNode("nornic:b", "second", []float32{0, 1, 0}))
	require.NoError(t, err)
	older, newer := svc.reserveNode("nornic:b", true), svc.reserveNode("nornic:b", true)
	for _, mutation := range []NodeMutation{newer, older} {
		requireReturnsDuringBuild(t, "a refresh", func() error {
			err := svc.RefreshNodeWithMutation(t.Context(), mutation)
			if entryRefused(err) {
				return nil
			}
			return err
		})
	}
	engine.open()
	require.NoError(t, <-built)
	require.Equal(t, 1, svc.EmbeddingCount(), "the budget has room for one vector")
	require.Equal(t, []string{"nornic:b"}, buildWriteSearchIDs(t, svc, "second"), "the rest of the node is in")
	require.Empty(t, svc.nodeMutations.pending)
	require.Empty(t, svc.mutationReservations.links)
}

// 4,000 overlapping reservations of one node need few installations: who reads under the
// lane has the writes of all that wait.
func TestRefreshesOfABurstAreInstalledTogether(t *testing.T) {
	store := newNamespacedMemoryEngine(t)
	_, err := store.CreateNode(t.Context(), pointNode("hot", []float32{1, 0, 0}, nil))
	require.NoError(t, err)
	svc := ownVectorService(t, store, 3)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	reserved := make([]NodeMutation, 4000)
	for i := range reserved {
		reserved[i] = svc.ReserveNodeMutation("hot")
	}
	lane := svc.mutationLane("hot")
	before := lane.installed
	var all sync.WaitGroup
	for _, mutation := range reserved {
		all.Go(func() {
			if err := svc.RefreshNodeWithMutation(t.Context(), mutation); err != nil {
				t.Error(err)
			}
		})
	}
	all.Wait()
	require.EqualValues(t, 1, lane.installed-before)
	require.Empty(t, svc.nodeMutations.pending)
	require.Empty(t, svc.mutationReservations.links)
}

// 200 writers of one node, each write reported beside its refresh: every writer
// finds its own state or a later one in the index when its refresh returns, all come to
// an end, and nothing stays reserved.
func TestRefreshOfOneNodeByManyWriters(t *testing.T) {
	store := newNamespacedMemoryEngine(t)
	hot := func(version float32) *storage.Node { return pointNode("hot", []float32{version, 0, 0}, nil) }
	_, err := store.CreateNode(t.Context(), hot(2))
	require.NoError(t, err)
	svc := ownVectorService(t, store, 3)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	indexed := func() float32 {
		svc.vectorIndex.mu.RLock()
		defer svc.vectorIndex.mu.RUnlock()
		return svc.vectorIndex.rawVectors[nodeNamedVectorKey("hot", "default")][0]
	}
	require.EqualValues(t, 2, indexed())
	var writes sync.Mutex
	version := float32(2)
	var writers, reports sync.WaitGroup
	for range 200 {
		writers.Go(func() {
			for range 20 {
				writes.Lock()
				version++
				mine := version
				err := store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: hot(mine)})
				writes.Unlock()
				if err != nil {
					t.Error(err)
					return
				}
				reports.Go(func() {
					if err := svc.RefreshNodeWithMutation(t.Context(), svc.ReserveNodeMutation("hot")); err != nil {
						t.Error(err)
					}
				})
				if err := svc.RefreshNode(t.Context(), "hot"); err != nil {
					t.Error(err)
				}
				if got := indexed(); got < mine {
					t.Errorf("wrote %g, and the index has %g when the refresh returns", mine, got)
				}
			}
		})
	}
	writers.Wait()
	reports.Wait()
	require.Equal(t, version, indexed())
	require.Empty(t, svc.nodeMutations.pending)
	require.Empty(t, svc.mutationReservations.links)
}
