package storage

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// numberedPresence is the presence of a reader that numbers node "n<k>" k.
func numberedPresence(t *testing.T, engine Engine) *NodePresence {
	t.Helper()
	presence := NewNodePresence(engine, func(id NodeID) (uint32, bool) {
		number, err := strconv.Atoi(strings.TrimPrefix(string(id), "n"))
		return uint32(number), err == nil
	})
	require.NotNil(t, presence)
	return presence
}

func numberedSelection(count int, presence *NodePresence) NodeSelection {
	selection := NodeSelection{Presence: true, Seen: presence, IDs: make([]NodeID, count), Numbers: make([]uint32, count), Recheck: func([]bool) {}}
	for index := range selection.IDs {
		selection.IDs[index], selection.Numbers[index] = NodeID(fmt.Sprintf("n%d", index)), uint32(index)
	}
	return selection
}

func knownCount(presence *NodePresence, engine *NamespacedEngine, selection NodeSelection) int {
	count := 0
	for _, known := range presence.known(^uint64(0), qualifiedNodeIDs(engine.scope, selection.IDs), selection.Numbers) {
		if known {
			count++
		}
	}
	return count
}

// Nodes seen once are not asked for again, and every kind of write makes
// exactly the nodes it touches unknown.
func TestNodePresenceAsksAgainOnlyForWrittenNodes(t *testing.T) {
	badger := createTestBadgerEngine(t)
	engine, neighbour := NewNamespacedEngine(badger, "docs"), NewNamespacedEngine(badger, "other")
	const stored = 2000
	selectionNodes(t, engine, stored)
	selectionNodes(t, neighbour, 10)
	presence := numberedPresence(t, engine)
	selection := numberedSelection(stored, presence)
	require.Zero(t, knownCount(presence, engine, selection))
	require.Len(t, readSelection(t, engine, selection), stored)
	require.Equal(t, stored, knownCount(presence, engine, selection))

	ctx := t.Context()
	node, err := engine.GetNode(ctx, "n5")
	require.NoError(t, err)
	node.Properties["short"] = int64(-1)
	for name, step := range map[string]struct {
		write           func() error
		present, unseen int
	}{
		"another database": {func() error { return neighbour.DeleteNode(ctx, "n3") }, stored, 0},
		"update":           {func() error { return engine.UpdateNode(ctx, NodeUpdateRequest{After: node}) }, stored, 1},
		"deletion": {func() error {
			return engine.BulkDeleteNodes(ctx, []NodeID{"n7", "n8"})
		}, stored - 2, 2},
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, step.write())
			require.Equal(t, stored-step.unseen, knownCount(presence, engine, selection), "only the written nodes are unknown")
			require.Len(t, readSelection(t, engine, selection), step.present)
			for _, id := range []NodeID{"n7", "n8"} {
				if step.present < stored {
					_, err := engine.CreateNode(ctx, &Node{ID: id})
					require.NoError(t, err)
				}
			}
			require.Len(t, readSelection(t, engine, selection), stored)
			require.Equal(t, stored, knownCount(presence, engine, selection))
		})
	}

	transaction, err := badger.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, transaction.DeleteGraphNode(ctx, "docs:n1", CascadeEdges))
	require.Len(t, readSelection(t, engine, selection), stored, "an open transaction has written nothing yet")
	require.NoError(t, transaction.Commit())
	require.Len(t, readSelection(t, engine, selection), stored-1)

	require.NoError(t, badger.SetManualSuppression(ctx, StoredEntityNodeKind, "docs:n2", true))
	require.Len(t, readSelection(t, engine, selection), stored-2, "a hidden node is not visible, though it was seen")
	require.NoError(t, badger.SetManualSuppression(ctx, StoredEntityNodeKind, "docs:n2", false))
	require.Len(t, readSelection(t, engine, selection), stored-1)

	_, _, err = badger.DeleteByPrefix("docs:")
	require.NoError(t, err)
	require.Empty(t, readSelection(t, engine, selection), "a dropped database leaves nothing known")
}

func TestNodePresenceWithNumbersItDoesNotHave(t *testing.T) {
	engine := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	selectionNodes(t, engine, 10)
	presence := numberedPresence(t, engine)
	selection := numberedSelection(10, presence)
	selection.Numbers[4] = NodeWithoutNumber
	require.Len(t, readSelection(t, engine, selection), 10)
	require.Len(t, readSelection(t, engine, selection), 10)
	require.Equal(t, 9, knownCount(presence, engine, selection))
	require.Len(t, presence.seen, 1)
	selection.Numbers = selection.Numbers[:3]
	require.Len(t, readSelection(t, engine, selection), 10, "numbers that do not fit are left out")
	require.Nil(t, NewNodePresence(engineWithoutSelection{engine}, func(NodeID) (uint32, bool) { return 0, true }), "no proven view, no memory")
}

// What was seen counts for a view when the node has not changed since that view,
// whether the read that saw it was older or newer. The order in which commits
// report does not matter, only their versions do.
func TestNodePresenceDecidesByVersion(t *testing.T) {
	ids, numbers := []NodeID{"docs:n1"}, []uint32{1}
	start := func(t *testing.T) (*NodePresence, uint64, func(view uint64) bool, func(view uint64)) {
		presence := numberedPresence(t, NewNamespacedEngine(createTestBadgerEngine(t), "docs"))
		// Managed stores may reserve sparse timestamp ranges on open.
		// All injected events are relative to this observer's actual floor.
		base := presence.floor + 1
		return presence, base,
			func(view uint64) bool { return presence.known(base+view, ids, numbers)[0] },
			func(view uint64) { presence.remember(base+view, []int{0}, ids, numbers) }
	}
	t.Run("one change", func(t *testing.T) {
		presence, base, known, remember := start(t)
		require.False(t, known(10))
		presence.note("docs:n1", base+15) // deleted while the read at 10 runs
		require.False(t, known(20))
		remember(10)
		require.False(t, known(20), "seen before the change")
		remember(20)
		require.True(t, known(20))
		require.True(t, known(21))
		require.True(t, known(15), "unchanged between this view and the read")
		require.False(t, known(14), "the change came after this view")
	})
	t.Run("a change the view does not include", func(t *testing.T) {
		presence, base, known, remember := start(t)
		remember(10)
		presence.note("docs:n1", base+30)
		require.False(t, known(25))
		require.False(t, known(30))
		remember(25)
		require.False(t, known(30))
		remember(30)
		require.True(t, known(30))
		require.False(t, known(25))
	})
	t.Run("versions reported out of order", func(t *testing.T) {
		presence, base, known, remember := start(t)
		presence.note("docs:n1", base+30)
		presence.note("docs:n1", base+20)
		require.False(t, known(25))
		remember(25)
		require.False(t, known(30))
		remember(30)
		require.True(t, known(30))
		require.False(t, known(29))
	})
	t.Run("a commit whose nodes are not known", func(t *testing.T) {
		presence, base, known, remember := start(t)
		remember(10)
		presence.note("docs:n1", base+45)
		presence.note("", base+40)
		for _, view := range []uint64{35, 40, 44} {
			remember(view)
			require.False(t, known(view), "view %d", view)
			require.False(t, known(45), "seen at %d, changed at 45", view)
		}
		remember(45)
		require.True(t, known(45))
		require.False(t, known(44))
	})
	t.Run("more changes than are listed", func(t *testing.T) {
		presence, base, known, remember := start(t)
		remember(10)
		presence.note("docs:n1", base+20)
		require.False(t, known(20))
		remember(20)
		require.True(t, known(20))
		for index := range nodePresenceMaxChanged {
			presence.note(NodeID(fmt.Sprintf("docs:n%d", index+2)), base+50)
		}
		presence.note("docs:n2", base+50) // listed already, so nothing has to go
		require.LessOrEqual(t, len(presence.pending)+len(presence.taken), nodePresenceMaxChanged)
		require.True(t, known(50), "the change of n1 is no longer listed, but every view from then on includes it")
		require.True(t, known(20))
		require.False(t, known(19))
		presence.note("docs:one more", base+60)
		require.LessOrEqual(t, len(presence.pending)+len(presence.taken), nodePresenceMaxChanged)
		require.True(t, known(60))
		require.False(t, known(49))
		for index := 0; index <= nodePresenceMaxChanged; index++ {
			presence.note(NodeID(fmt.Sprintf("docs:m%d", index)), base+70)
		}
		require.False(t, known(70), "unread changes beyond the bound leave nothing known")
		remember(69)
		require.False(t, known(70))
		remember(70)
		require.True(t, known(70))
	})
}

// A deleted node that also lost its number cannot be cleared from the memory. The
// reader's recheck then sends the read to storage.
func TestNodePresenceOfANodeThatLostItsNumber(t *testing.T) {
	engine := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	selectionNodes(t, engine, 3)
	numbered := true
	presence := NewNodePresence(engine, func(NodeID) (uint32, bool) { return 1, numbered })
	selection := NodeSelection{IDs: []NodeID{"n1"}, Numbers: []uint32{1}, Presence: true, Seen: presence, Recheck: func(known []bool) { known[0] = known[0] && numbered }}
	require.Len(t, readSelection(t, engine, selection), 1)
	require.NoError(t, engine.DeleteNode(t.Context(), "n1"))
	numbered = false // the index drops the node after the hits were numbered
	for _, reader := range []string{"the one that takes the change in", "one after it"} {
		require.Empty(t, readSelection(t, engine, selection), reader)
	}
}

// Writes that are only buffered decide before anything remembered.
func TestNodePresenceWithBufferedWrites(t *testing.T) {
	badger := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	engine := NewNamespacedEngine(badger, "docs")
	// Without the background worker only a flush that cannot be cancelled applies
	// the buffer itself.
	selectionNodes(t, engine, 5)
	require.NoError(t, badger.FlushWriteBehind(context.Background()))
	selection := numberedSelection(6, numberedPresence(t, engine))
	require.Len(t, readSelection(t, engine, selection), 5)
	require.NoError(t, engine.DeleteNode(t.Context(), "n2"))
	_, err := engine.CreateNode(t.Context(), &Node{ID: "n5"})
	require.NoError(t, err)
	for _, state := range []string{"buffered", "flushed"} {
		present := readSelection(t, engine, selection)
		require.Len(t, present, 5, state)
		require.NotContains(t, present, 2, state)
		require.NoError(t, badger.FlushWriteBehind(context.Background()))
	}
}

// Whatever runs beside it, a read that starts after a write was acknowledged
// sees that write.
func TestNodePresenceBesideWriters(t *testing.T) {
	engine := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	const stored, writers, rounds = 400, 4, 60
	selectionNodes(t, engine, stored)
	selection := numberedSelection(stored, numberedPresence(t, engine))
	var work sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		work.Go(func() {
			for round := 0; round < rounds; round++ {
				number := writer + writers*(round%20)
				id := NodeID(fmt.Sprintf("n%d", number))
				check := func(want bool) {
					found := false
					if err := engine.ReadNodeSelection(t.Context(), selection, func(position int, _ *Node) error {
						found = found || position == number
						return nil
					}); err != nil || found != want {
						t.Errorf("node %s: present %v, want %v (%v)", id, found, want, err)
					}
				}
				if err := engine.DeleteNode(t.Context(), id); err != nil {
					t.Error(err)
				}
				check(false)
				if _, err := engine.CreateNode(t.Context(), &Node{ID: id}); err != nil {
					t.Error(err)
				}
				check(true)
			}
		})
	}
	work.Wait()
	require.Len(t, readSelection(t, engine, selection), stored)
}
