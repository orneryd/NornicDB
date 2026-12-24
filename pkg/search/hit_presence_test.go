package search

import (
	"context"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Two searches have asked for the slot of the same hit. Then its document loses the
// slot, the node is deleted, and the first search takes that change in while the
// node has no slot. An older image of the node is indexed again, as while a rebuild
// catches up. What the second search holds must not count for the deleted node.
func TestPresenceOfAHitThatLostItsSlot(t *testing.T) {
	for name, change := range map[string]struct {
		lose     func(*FulltextIndexV2)
		sameSlot bool
	}{
		// All slots are given anew, so the node gets the same one again.
		"cleared": {func(index *FulltextIndexV2) { index.Clear() }, true},
		// Within a generation no slot is given twice.
		"removed": {func(index *FulltextIndexV2) { index.Remove("n0") }, false},
	} {
		t.Run(name, func(t *testing.T) {
			engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "docs")
			_, err := engine.CreateNode(t.Context(), &storage.Node{ID: "n0", Properties: map[string]any{"text": "common"}})
			require.NoError(t, err)
			service := NewService(engine, 2, nil)
			t.Cleanup(func() { require.NoError(t, service.Close()) })
			require.NoError(t, service.BuildIndexes(t.Context()))
			ids := []storage.NodeID{"n0"}
			read := func(selection storage.NodeSelection) (count int) {
				require.NoError(t, storage.ReadNodeSelectionThrough(t.Context(), engine, selection, func(int, *storage.Node) error { count++; return nil }))
				return count
			}
			require.Equal(t, 1, read(service.presenceSelection(ids, nil)))

			first, second := service.presenceSelection(ids, nil), service.presenceSelection(ids, nil)
			require.NotNil(t, second.Seen)
			require.Same(t, first.Seen, second.Seen)
			index := service.fulltext().(*FulltextIndexV2)
			change.lose(index)
			require.NoError(t, engine.DeleteNode(t.Context(), "n0"))
			require.Zero(t, read(first))
			index.Index("n0", "common", nil, nil, false)
			slot, indexed := index.documentSlot("n0")
			require.True(t, indexed)
			require.Equal(t, change.sameSlot, slot == second.Numbers[0])
			require.Zero(t, read(second), "a deleted node")
			require.Zero(t, read(service.presenceSelection(ids, nil)), "a new selection")
		})
	}
}

// heldSelectionEngine holds each selection read back until it is let go.
type heldSelectionEngine struct {
	*storage.NamespacedEngine
	held chan chan struct{} // nil: nothing is held
}

func (e *heldSelectionEngine) GetInnerEngine() storage.Engine { return e.NamespacedEngine }
func (e *heldSelectionEngine) PreservesEventView()            {}

func (e *heldSelectionEngine) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	if e.held != nil {
		proceed := make(chan struct{})
		e.held <- proceed
		select {
		case <-proceed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return e.NamespacedEngine.ReadNodeSelection(ctx, selection, visit)
}

// The same through the search itself, with the index cleared and filled again
// between the ranking of a hit and the question whether it exists.
func TestSearchWhileTheIndexIsFilledAnew(t *testing.T) {
	engine := &heldSelectionEngine{NamespacedEngine: storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "docs")}
	node := &storage.Node{ID: "n0", Properties: map[string]any{"text": "common"}}
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	service := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	type answer struct {
		hits int
		err  error
	}
	search := func(query string) answer {
		response, err := service.Search(t.Context(), query, nil, hitReadOptions(func(o *SearchOptions) { o.HitNodes = HitNodeIdentity }))
		if err != nil {
			return answer{err: err}
		}
		return answer{hits: len(response.Results)}
	}
	require.Equal(t, answer{hits: 1}, search("common"))
	require.NotNil(t, service.hitPresence.presence)

	engine.held = make(chan chan struct{}, 2)
	start := func(query string) (proceed chan struct{}, done chan answer) {
		done = make(chan answer, 1)
		go func() { done <- search(query) }()
		select {
		case proceed = <-engine.held:
		case <-time.After(time.Minute):
			require.Fail(t, "the search does not ask for its hits")
		}
		return proceed, done
	}
	first, firstDone := start("common first")
	second, secondDone := start("common second")
	require.NoError(t, service.ClearIndexes())
	require.NoError(t, engine.DeleteNode(t.Context(), "n0"))
	close(first)
	require.Equal(t, answer{}, <-firstDone)
	require.NoError(t, service.IndexNode(node))
	close(second)
	require.Equal(t, answer{}, <-secondDone, "a deleted node")
}
