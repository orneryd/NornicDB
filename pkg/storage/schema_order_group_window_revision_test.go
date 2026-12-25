package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVisitPropertyIndexGroupsWindowRejectsMovedPosting(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
	for _, row := range []struct {
		id   NodeID
		rank int64
	}{{"a", 1}, {"b", 20}, {"c", 30}} {
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", row.id, row.rank))
	}
	var first []NodeID
	exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 1, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
		first = append(first, ids...)
		return true
	})
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, []NodeID{"a"}, first)
	require.False(t, next.Complete())

	// The next window cannot seek after rank 1: b moved behind it. The
	// collector must restart with one complete snapshot instead of omitting b.
	require.NoError(t, sm.PropertyIndexDelete("Item", "rank", "b", int64(20)))
	require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "b", int64(0)))
	called := false
	_, _, err = sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 1, next, func([]NodeID) bool {
		called = true
		return true
	})
	require.ErrorIs(t, err, ErrPropertyIndexWindowChanged)
	require.False(t, called, "a changed window must not return a partial page")
}

func TestVisitPropertyIndexGroupsWindowRejectsMovedPendingPosting(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
	require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "test:a", int64(1)))
	require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "test:c", int64(30)))
	w := &WriteBehindBuffer{active: newCommitBuffer()}
	sm.attachPendingWrites(w, "test")
	oldB := &Node{ID: "test:b", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": int64(20)}}
	w.AppendCommit(bufferedCommit{ops: []Operation{{Type: OpCreateNode, Node: oldB}}})
	exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 1, PropertyIndexGroupContinuation{}, func([]NodeID) bool { return true })
	require.NoError(t, err)
	require.True(t, exists)
	require.False(t, next.Complete())

	newB := &Node{ID: "test:b", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": int64(0)}}
	w.AppendCommit(bufferedCommit{ops: []Operation{{Type: OpUpdateNode, OldNode: oldB, Node: newB}}})
	called := false
	_, _, err = sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 1, next, func([]NodeID) bool {
		called = true
		return true
	})
	require.ErrorIs(t, err, ErrPropertyIndexWindowChanged)
	require.False(t, called)
}
