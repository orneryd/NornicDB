package storage

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
)

// The IDs of a label come from its index and the buffered writes, with and without a
// write-behind buffer. A body that cannot be read does not end the visit.
func TestNodeIDsOfALabelReadNoBody(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		t.Run(map[bool]string{false: "durable", true: "write-behind"}[buffered], func(t *testing.T) {
			dir := t.TempDir()
			base, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, WriteBehind: buffered, WriteBehindInterval: time.Hour}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = base.Close() })
			node := func(id NodeID, label string) *Node {
				return &Node{ID: id, Labels: []string{label}, Properties: map[string]any{"text": "body"}}
			}
			for id, label := range map[NodeID]string{"a:1": "Doc", "a:2": "Doc", "a:3": "Doc", "a:4": "Other", "a:6": "Doc", "b:1": "Doc"} {
				_, err := base.CreateNode(t.Context(), node(id, label))
				require.NoError(t, err)
			}
			require.NoError(t, base.FlushWriteBehind(t.Context()))
			require.NoError(t, base.withUpdate(t.Context(), updateRequest{scope: cacheWriteScope{known: true}}, func(txn *badger.Txn) error { return txn.Set(nodeKey("a:2"), nil) }))
			// These stay in the buffer, if there is one.
			_, err = base.CreateNode(t.Context(), node("a:5", "Doc"))
			require.NoError(t, err)
			require.NoError(t, base.DeleteNode(t.Context(), "a:3"))
			require.NoError(t, base.UpdateNode(t.Context(), NodeUpdateRequest{After: node("a:6", "Other")}))

			namespace := NewNamespacedEngine(base, "a")
			ids, err := NodeIDsByLabel(t.Context(), namespace, "Doc", 0)
			require.NoError(t, err)
			slices.Sort(ids)
			require.Equal(t, []NodeID{"1", "2", "5"}, ids)
			all, err := NodeIDsByLabel(t.Context(), base, "Doc", 0)
			require.NoError(t, err)
			require.Len(t, all, 4)
			ids, err = NodeIDs(t.Context(), namespace) // of every label
			require.NoError(t, err)
			slices.Sort(ids)
			require.Equal(t, []NodeID{"1", "2", "4", "5", "6"}, ids)
			all, err = NodeIDs(t.Context(), base)
			require.NoError(t, err)
			require.Len(t, all, 6)
			for limit := 1; limit <= 3; limit++ {
				some, err := NodeIDsByLabel(t.Context(), namespace, "Doc", limit)
				require.NoError(t, err)
				require.Len(t, some, limit)
			}
		})
	}
}

// A statement that has ended does not walk the rest of the buffered nodes.
func TestNodeIDsOfALabelEndWithTheStatement(t *testing.T) {
	base, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: t.TempDir(), WriteBehind: true, WriteBehindInterval: time.Hour}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = base.Close() })
	const buffered = 3 * bulkReadCancellationInterval
	for i := range buffered {
		_, err := base.CreateNode(t.Context(), &Node{ID: NodeID(fmt.Sprint("a:", i)), Labels: []string{"Doc"}})
		require.NoError(t, err)
	}
	ctx, end := context.WithCancel(t.Context())
	visited := 0
	err = base.ForEachNodeIDByLabel(ctx, "Doc", func(NodeID) bool {
		end()
		visited++
		return true
	})
	require.ErrorIs(t, err, context.Canceled)
	require.LessOrEqual(t, visited, bulkReadCancellationInterval)
}
