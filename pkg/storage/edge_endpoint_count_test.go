package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSparseEndpointCount(t *testing.T) {
	ctx := t.Context()
	db := createTestBadgerEngine(t)
	store := NewNamespacedEngine(db, "links")
	for _, id := range []NodeID{"x", "y"} {
		_, err := store.CreateNode(ctx, &Node{ID: id, Labels: []string{"Thing"}})
		require.NoError(t, err)
	}
	for _, edge := range []*Edge{
		{ID: "a", StartNode: "x", EndNode: "y", Type: "A"},
		{ID: "b", StartNode: "x", EndNode: "y", Type: "B"},
		{ID: "c", StartNode: EdgeEndpointID("a"), EndNode: EdgeEndpointID("b"), Type: "A"},
		{ID: "n", StartNode: "x", EndNode: EdgeEndpointID("b"), Type: "N"},
		{ID: "f", StartNode: EdgeEndpointID("a"), EndNode: "y", Type: "A"},
		{ID: "s", StartNode: EdgeEndpointID("a"), EndNode: EdgeEndpointID("a"), Type: "N"},
	} {
		require.NoError(t, store.CreateEdge(ctx, edge))
	}
	request := CountStoreReadRequest{Kind: CountStoreRelationshipsByType, Namespace: "links", HiddenLabelPrefix: "_"}
	for _, tc := range []struct {
		types []string
		want  int64
	}{
		{nil, 2}, {[]string{"A"}, 1}, {[]string{"N"}, 0}, {[]string{"B", "A", "B"}, 2},
	} {
		request.Types = tc.types
		ans, err := db.ReadCountStore(ctx, request)
		require.NoError(t, err)
		require.True(t, ans.DescribesRows, "types=%v, answer=%+v", tc.types, ans)
		require.Equal(t, tc.want, ans.Count, "types=%v", tc.types)
	}
	request.Types = nil
	request.Kind = CountStoreRelationshipsByStartLabel
	request.Name = "Thing"
	ans, err := db.ReadCountStore(ctx, request)
	require.NoError(t, err)
	require.False(t, ans.DescribesRows)
	request.Kind = CountStoreRelationshipsByType
	request.Name = ""
	// Many links on the same two endpoints must still bound the work.
	var more []*Edge
	for i := 0; i < 256; i++ {
		more = append(more, &Edge{ID: EdgeID(fmt.Sprintf("more%d", i)), StartNode: EdgeEndpointID("a"), EndNode: "y", Type: "A"})
	}
	require.NoError(t, store.BulkCreateEdges(ctx, more))
	ans, err = db.ReadCountStore(ctx, request)
	require.NoError(t, err)
	require.False(t, ans.DescribesRows)
}

func TestSparseEndpointCountStaged(t *testing.T) {
	ctx := t.Context()
	db := newIsolatedBadgerEngine(t)
	createEdgeEndpoints(t, db)
	require.NoError(t, db.CreateEdge(ctx, &Edge{ID: "test:a1", StartNode: "test:a", EndNode: "test:b", Type: "T"}))
	tx := beginPinnedTransaction(t, db)
	t.Cleanup(func() { _ = tx.Rollback() })
	request := CountStoreReadRequest{Kind: CountStoreRelationshipsByType, Namespace: "test"}
	scoped, ok, err := tx.ScopeCountStoreRead(ctx, request)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: "test:link", StartNode: "test:b", EndNode: physicalEndpointSlot("test:a1"), Type: "T"}))
	staged, tracked, err := tx.PendingCountStoreDelta(ctx, request)
	require.NoError(t, err)
	require.True(t, tracked)
	require.False(t, staged.DescribesRows)
	ans, err := db.ReadCountStore(ctx, scoped)
	require.NoError(t, err)
	require.False(t, ans.DescribesRows)
}

func TestSparseEndpointCountBufferedScope(t *testing.T) {
	ctx := t.Context()
	db := newReadSnapshotTestEngine(t, true)
	createEdgeEndpoints(t, db)
	require.NoError(t, db.CreateEdge(ctx, &Edge{ID: "test:a1", StartNode: "test:a", EndNode: "test:b", Type: "T"}))
	bufferedWrite(t, db, func(tx *BadgerTransaction) error {
		return tx.CreateEdge(ctx, &Edge{ID: "test:link", StartNode: "test:b", EndNode: physicalEndpointSlot("test:a1"), Type: "T"})
	})
	check := func(certified bool) {
		t.Helper()
		ans, err := db.ReadCountStore(ctx, CountStoreReadRequest{Kind: CountStoreRelationshipsByType, Namespace: "test"})
		require.NoError(t, err)
		require.Equal(t, certified, ans.DescribesRows)
		if certified {
			require.Equal(t, int64(1), ans.Count)
		}
	}
	check(false)
	require.NoError(t, db.FlushWriteBehind(ctx))
	check(true)
	// A pending mutation in another database cannot change this count.
	other, err := db.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer other.Rollback()
	require.NoError(t, other.SetImplicit(true))
	require.NoError(t, other.SetNamespace("other"))
	_, err = other.CreateNode(ctx, &Node{ID: "other:c"})
	require.NoError(t, err)
	require.NoError(t, other.Commit())
	require.Positive(t, db.writeBehind.PendingOps())
	check(true)
	bufferedWrite(t, db, func(tx *BadgerTransaction) error {
		return tx.DeleteEdge(ctx, "test:link")
	})
	check(false)
	require.NoError(t, db.FlushWriteBehind(ctx))
	check(true)
}
