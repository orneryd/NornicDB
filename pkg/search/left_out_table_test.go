package search

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// brokenSnapshot is an engine whose snapshots can stop reading nodes.
type brokenSnapshot struct {
	*storage.NamespacedEngine
	broken *bool
}

func (e brokenSnapshot) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := storage.OpenReadSnapshot(ctx, e.NamespacedEngine)
	return brokenView{view, e.broken}, err
}

type brokenView struct {
	storage.ReadSnapshotView
	broken *bool
}

func (v brokenView) IterateNodes(fn func(*storage.Node) bool) error {
	if *v.broken {
		return errors.New("the snapshot reads no node")
	}
	return v.ReadSnapshotView.IterateNodes(fn)
}

// What the index knows of a node changes only where its content does: with what happens
// to the node, or when the index is emptied. A build that begins, fails, or is repeated
// ends nothing by that. Each row is a history; limited are the exact hits of a client that
// may not read the whole graph, full those of one that may.
func TestWhatTheIndexWasOffered(t *testing.T) {
	const oneVector = 3 * 8
	node := func(id string, vec []float32) *storage.Node {
		node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"n": int64(1)}}
		if vec != nil {
			node.Properties["vec"] = vec
		}
		return node
	}
	vectors := map[string][]float32{"a": {1, 0, 0}, "b": {1, 1, 0}, "c": {1, 2, 0}}
	type world struct {
		*testing.T
		engine *storage.NamespacedEngine
		svc    *Service
		broken *bool
	}
	store := func(w world, ids ...string) {
		for _, id := range ids {
			_, err := w.engine.CreateNode(w.Context(), node(id, vectors[id]))
			require.NoError(w, err)
		}
	}
	change := func(w world, id string, vec []float32) {
		require.NoError(w, w.engine.UpdateNode(w.Context(), storage.NodeUpdateRequest{After: node(id, vec)}))
	}
	build := func(w world) { require.NoError(w, w.svc.BuildIndexes(w.Context())) }
	refresh := func(w world, id string) { require.NoError(w, w.svc.RefreshNode(w.Context(), storage.NodeID(id))) }
	over := func(w world, err error) { require.ErrorIs(w, err, ErrIndexMemoryBudgetExceeded) }
	refusedAtAWrite := func(w world) {
		store(w, "a")
		build(w)
		store(w, "b")
		over(w, w.svc.RefreshNode(w.Context(), "b"))
	}
	for name, row := range map[string]struct {
		limit         int64
		history       func(world)
		limited, full []string
	}{
		"a build that ends": {0, func(w world) {
			store(w, "a", "b")
			build(w)
		}, []string{"a", "b"}, []string{"a", "b"}},
		"b is refused at a write": {oneVector, refusedAtAWrite, []string{"a"}, []string{"a"}},
		"b is refused, and the next build fails": {oneVector, func(w world) {
			refusedAtAWrite(w)
			over(w, w.svc.BuildIndexes(w.Context()))
		}, []string{"a"}, []string{"a"}},
		"b is refused, and two builds fail": {oneVector, func(w world) {
			refusedAtAWrite(w)
			over(w, w.svc.BuildIndexes(w.Context()))
			over(w, w.svc.BuildIndexes(w.Context()))
		}, []string{"a"}, []string{"a"}},
		"the first build fails at b": {oneVector, func(w world) {
			store(w, "a", "b", "c")
			over(w, w.svc.BuildIndexes(w.Context()))
		}, []string{"a"}, []string{"a"}},
		"a later build fails before it has read a node": {0, func(w world) {
			store(w, "a", "b")
			build(w)
			*w.broken = true
			require.Error(w, w.svc.BuildIndexes(w.Context()))
		}, []string{"a", "b"}, []string{"a", "b"}},
		"no build, a is written and b only stored": {0, func(w world) {
			store(w, "a", "b")
			refresh(w, "a")
		}, []string{"a"}, []string{"a"}},
		"cleared, b is taken, and the index of its property goes": {0, func(w world) {
			store(w, "a", "b")
			build(w)
			require.NoError(w, w.svc.ClearVectorIndex())
			refresh(w, "b")
			w.svc.RemovePropertyVectorIndex("vec")
		}, []string{"b"}, nil},
		"cleared, b is taken without a vector and then gets one unannounced": {0, func(w world) {
			store(w, "a", "b")
			build(w)
			require.NoError(w, w.svc.ClearVectorIndex())
			change(w, "b", nil)
			refresh(w, "b")
			change(w, "b", vectors["b"])
		}, []string{"b"}, nil},
		"a is dropped and still stored": {0, func(w world) {
			store(w, "a", "b")
			build(w)
			require.NoError(w, w.svc.RemoveNode("a"))
		}, []string{"b"}, []string{"b"}},
		"a is dropped, and then taken again": {0, func(w world) {
			store(w, "a", "b")
			build(w)
			require.NoError(w, w.svc.RemoveNode("a"))
			refresh(w, "a")
		}, []string{"a", "b"}, []string{"a", "b"}},
		"a is dropped, and the next build takes it": {0, func(w world) {
			store(w, "a", "b")
			build(w)
			require.NoError(w, w.svc.RemoveNode("a"))
			build(w)
		}, []string{"a", "b"}, []string{"a", "b"}},
		"cleared and built again, then b gets a vector unannounced": {0, func(w world) {
			store(w, "a", "b")
			change(w, "b", nil)
			build(w)
			require.NoError(w, w.svc.ClearVectorIndex())
			build(w)
			change(w, "b", vectors["b"])
		}, []string{"a", "b"}, []string{"a"}},
	} {
		t.Run(name, func(t *testing.T) {
			broken := false
			engine := newNamespacedEngine(t).(*storage.NamespacedEngine)
			svc := NewService(brokenSnapshot{engine, &broken}, 3, &ServiceOptions{VectorMemoryMaxBytes: row.limit})
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			svc.FixVectorDimensions()
			svc.SetFulltextProperties([]string{"text"})
			row.history(world{t, engine, svc, &broken})
			requireVecHits(t, svc, row.limited, row.full)
		})
	}

	// A start that compares with saved files cannot read x. The search passes over x,
	// whether the files had an entry of it or not.
	for name, old := range map[string][]float32{"with an old entry": {0, 1, 0}, "without an old entry": nil} {
		t.Run("a start that compares cannot read x, "+name, func(t *testing.T) {
			engine, dir := newNamespacedEngine(t).(*storage.NamespacedEngine), t.TempDir()
			w := world{T: t, engine: engine}
			open := func(engine storage.Engine) *Service {
				svc := NewService(engine, 3, nil)
				t.Cleanup(func() { _ = svc.Close() })
				svc.FixVectorDimensions()
				svc.SetFulltextProperties([]string{"text"})
				svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
				svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
				svc.SetPersistenceEnabled(true)
				require.NoError(t, svc.BuildIndexes(t.Context()))
				return svc
			}
			store(w, "a")
			_, err := engine.CreateNode(t.Context(), node("x", old))
			require.NoError(t, err)
			first := open(engine)
			first.PersistIndexesToDisk()
			require.NoError(t, first.Close())
			store(w, "b") // so that the files are compared and not taken as they are
			svc := open(unreadableBuild{NamespacedEngine: engine, id: "x"})
			require.EqualValues(t, 1, svc.GetBuildProgress().UnreadableNodes)
			hits, err := svc.VectorQueryNodes(readsDocs(t), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 10})
			require.NoError(t, err)
			require.Equal(t, []string{"a", "b"}, propertyVectorQueryIDs(hits))
		})
	}
}

// changingSnapshot is an engine whose snapshots cannot read the node unread, and whose
// scan can fail at its end.
type changingSnapshot struct {
	*storage.NamespacedEngine
	unread *storage.NodeID
	fails  *bool
}

func (e changingSnapshot) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := storage.OpenReadSnapshot(ctx, e.NamespacedEngine)
	return failingScan{unreadableSnapshot{view, *e.unread}, e.fails}, err
}

type failingScan struct {
	unreadableSnapshot
	fails *bool
}

func (s failingScan) IterateSearchNodesSkipping(ctx context.Context, fn func(*storage.Node) bool, skip func(storage.NodeID)) error {
	err := s.unreadableSnapshot.IterateSearchNodesSkipping(ctx, fn, skip)
	if err == nil && *s.fails {
		return errors.New("the scan fails at its end")
	}
	return err
}

// noteWorld is a service over a changingSnapshot, with what a history does to it.
type noteWorld struct {
	*testing.T
	engine *storage.NamespacedEngine
	svc    *Service
	unread *storage.NodeID
	fails  *bool
}

func newNoteWorld(t *testing.T, limit int64) noteWorld {
	w := noteWorld{t, newNamespacedEngine(t).(*storage.NamespacedEngine), nil, new(storage.NodeID), new(bool)}
	w.svc = NewService(changingSnapshot{w.engine, w.unread, w.fails}, 3, &ServiceOptions{VectorMemoryMaxBytes: limit})
	t.Cleanup(func() { require.NoError(t, w.svc.Close()) })
	w.svc.FixVectorDimensions()
	w.svc.SetFulltextProperties([]string{"text"})
	return w
}

func (w noteWorld) store(id string, vec []float32) {
	node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"n": int64(1)}}
	if vec != nil {
		node.Properties["vec"] = vec
	}
	_, err := w.engine.CreateNode(w.Context(), node)
	require.NoError(w, err)
}

func (w noteWorld) build() { require.NoError(w, w.svc.BuildIndexes(w.Context())) }

func (w noteWorld) refresh(id storage.NodeID) error { return w.svc.RefreshNode(w.Context(), id) }

// That a build could not read a node is the result of that build. It holds until the next
// one that goes over every stored node, which leaves its own result.
func TestWhatABuildCouldNotReadIsReplacedByTheNextCompleteBuild(t *testing.T) {
	for name, row := range map[string]struct {
		history       func(noteWorld)
		noted         bool
		limited, full []string
	}{
		"nothing more": {func(noteWorld) {}, true, []string{"a"}, []string{"a"}},
		"two more builds cannot read x": {func(w noteWorld) {
			w.build()
			w.build()
		}, true, []string{"a"}, []string{"a"}},
		"the next build reads x": {func(w noteWorld) {
			*w.unread = ""
			w.build()
		}, false, []string{"a", "x"}, []string{"a", "x"}},
		"the next build reads x and cannot read y": {func(w noteWorld) {
			w.store("y", []float32{1, 2, 0})
			*w.unread = "y"
			w.build()
			require.True(w, w.svc.buildSkipped("y"))
		}, false, []string{"a", "x"}, []string{"a", "x"}},
		"the next build fails": {func(w noteWorld) {
			*w.unread, *w.fails = "", true
			require.Error(w, w.svc.BuildIndexes(w.Context()))
		}, true, []string{"a"}, []string{"a"}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newNoteWorld(t, 0)
			w.store("a", []float32{1, 0, 0})
			w.store("x", []float32{1, 1, 0})
			*w.unread = "x"
			w.build()
			row.history(w)
			require.Equal(t, row.noted, w.svc.buildSkipped("x"))
			requireVecHits(t, w.svc, row.limited, row.full)
		})
	}
}

// Nobody tells the index that a node is gone. Whatever is noted of the node, no note is
// left once a build has gone over every stored node, and a node that is stored later with
// the same ID is found like any other.
func TestNoNoteOfAGoneNodeOutlastsACompleteBuild(t *testing.T) {
	const oneVector = 3 * 8
	first, other := []float32{1, 0, 0}, []float32{1, 1, 0}
	for name, row := range map[string]struct {
		limit   int64
		history func(noteWorld)
	}{
		"x is refused at a write": {oneVector, func(w noteWorld) {
			w.build()
			w.store("x", other)
			require.ErrorIs(w, w.refresh("x"), ErrIndexMemoryBudgetExceeded)
		}},
		"a build cannot read x": {0, func(w noteWorld) {
			w.store("x", other)
			*w.unread = "x"
			w.build()
		}},
		"a build cannot read x, and fails": {0, func(w noteWorld) {
			w.build()
			w.store("x", other)
			*w.unread, *w.fails = "x", true
			require.Error(w, w.svc.BuildIndexes(w.Context()))
		}},
		"x is dropped": {0, func(w noteWorld) {
			w.store("x", other)
			w.build()
			require.NoError(w, w.svc.RemoveNode("x"))
		}},
		"x is taken without a vector before any build": {0, func(w noteWorld) {
			w.store("x", nil)
			require.NoError(w, w.refresh("x"))
		}},
		"x is taken, and the index of its property goes": {0, func(w noteWorld) {
			w.store("x", other)
			require.NoError(w, w.refresh("x"))
			w.svc.RemovePropertyVectorIndex("vec")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newNoteWorld(t, row.limit)
			w.store("a", first)
			row.history(w)
			notes := w.svc.leftOut
			_, reason := notes.reasons["x"]
			_, unread := notes.unread["x"]
			_, taken := notes.taken["x"]
			require.True(t, reason || unread || taken, "x is noted: %+v", notes)

			require.NoError(t, w.engine.DeleteNode(t.Context(), "x"))
			*w.unread, *w.fails = "", false
			w.build()
			require.Equal(t, leftOutNodes{offeredAll: true}, w.svc.leftOut)
			w.store("x", other)
			requireVecHits(t, w.svc, []string{"a", "x"}, []string{"a"})
		})
	}
}
