package storage

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPendingNodeIndexReplaceAddsUnlistedPrev covers replace's contract
// (#1043 follow-up): when prev was never listed (the committed version the
// write-behind buffer hands in for a node it doesn't hold yet), an update
// that keeps the tracked values must still list the new version. When prev
// is listed, such an update keeps the existing entries.
func TestPendingNodeIndexReplaceAddsUnlistedPrev(t *testing.T) {
	index := newPendingNodeIndex()
	require.NoError(t, index.track(t.Context(), "User", "id", func(NodeID) *Node { return nil }))
	committed := &Node{ID: "u1", Labels: []string{"User"}, Properties: map[string]any{"id": int64(1), "v": int64(0)}}
	updated := &Node{ID: "u1", Labels: []string{"User"}, Properties: map[string]any{"id": int64(1), "v": int64(1)}}

	require.False(t, index.listed(committed))
	index.replace(committed, updated)
	require.True(t, index.listed(updated), "an unlisted prev must not skip the add")
	key := pendingValueKey{label: "User", property: "id", value: mustIndexValueKey(t, int64(1))}
	require.Equal(t, []NodeID{"u1"}, index.byValue[key])

	again := &Node{ID: "u1", Labels: []string{"User"}, Properties: map[string]any{"id": int64(1), "v": int64(2)}}
	index.replace(updated, again)
	require.Equal(t, []NodeID{"u1"}, index.byValue[key], "a listed prev with the same tracked values keeps its entries")
	require.True(t, index.listed(again))

	unlabelled := &Node{ID: "n1", Properties: map[string]any{"v": int64(0)}}
	require.True(t, index.listed(unlabelled), "a node without labels has no entries to miss")
}

// TestPendingNaNIsNotListedByValue: NaN equals nothing, so a list of the nodes
// that hold it would only be searched by each further write of such a node.
func TestPendingNaNIsNotListedByValue(t *testing.T) {
	node := func(id NodeID, value float64) *Node {
		return &Node{ID: id, Labels: []string{"Item"}, Properties: map[string]any{"v": value}}
	}
	index := newPendingNodeIndex()
	first, second := node("first", math.NaN()), node("second", math.NaN())
	index.add(first) // pending before the property is tracked
	require.NoError(t, index.track(t.Context(), "Item", "v", func(NodeID) *Node { return first }))
	index.add(second)
	pair := nodePropertyKey{label: "Item", property: "v"}
	require.Empty(t, index.byValue)
	require.Equal(t, map[NodeID]interface{}{"first": nanIndexKey{}, "second": nanIndexKey{}}, index.byProperty[pair])
	index.replace(first, node("first", 1))
	index.remove(second)
	require.Equal(t, map[pendingValueKey][]NodeID{{label: "Item", property: "v", value: 1.0}: {"first"}}, index.byValue)
	require.Equal(t, map[NodeID]interface{}{"first": 1.0}, index.byProperty[pair])
}

func mustIndexValueKey(t *testing.T, value any) interface{} {
	t.Helper()
	key, ok, err := indexValueKey(t.Context(), value)
	require.NoError(t, err)
	require.True(t, ok)
	return key
}
