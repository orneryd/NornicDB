package storage

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPackedEdgeWindowMatchesScopedAdjacency(t *testing.T) {
	db := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	scope := NewNamespacedEngine(db, "test")
	seedRelDatabase(t, scope,
		relEdge("zx", "x", "y", "R", map[string]any{"rank": int64(1)}),
		relEdge("ax", "x", "y", "R", map[string]any{"rank": int64(2)}),
		relEdge("self", "x", "x", "R", map[string]any{"note": "self"}),
		relEdge("type", "x", "q", "T", nil))
	seedRelDatabase(t, NewNamespacedEngine(db, "other"),
		relEdge("ax", "x", "y", "R", map[string]any{"note": "foreign"}))
	ctx := t.Context()

	for _, dir := range []AdjacentEdgeDirection{AdjacentOutgoing, AdjacentIncoming} {
		req := AdjacentEdgeRead{Direction: dir, Types: []string{"R"}, ReadPolicy: SnapshotEdgeMatch}
		window, err := OpenPackedEdgeWindow(ctx, scope, req, 1<<20)
		require.NoError(t, err)
		require.NotNil(t, window)
		t.Cleanup(window.Close)
		require.True(t, window.Available())
		for _, source := range []NodeID{"x", "y", "missing"} {
			ordinary := req
			ordinary.Node = source
			want, err := scope.ReadAdjacentEdges(ctx, ordinary)
			require.NoError(t, err)
			got, err := window.Source(ctx, source)
			require.NoError(t, err)
			require.Equal(t, len(want), len(got))
			for i := range want {
				require.Equal(t, want[i], got[i])
			}
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = window.Source(canceled, "x")
		require.ErrorIs(t, err, context.Canceled)
		window.Close()
		require.False(t, window.Available())
		_, err = window.Source(ctx, "x")
		require.ErrorIs(t, err, ErrStorageClosed)
	}

	req := AdjacentEdgeRead{Direction: AdjacentOutgoing, Types: []string{"R"}, ReadPolicy: SnapshotEdgeMatch}
	window, err := OpenPackedEdgeWindow(ctx, scope, req, 1)
	require.NoError(t, err)
	require.Nil(t, window)

	wrapped := NewNamespacedEngine(&adjacencyOverrideDecorator{BadgerEngine: db}, "test")
	window, err = OpenPackedEdgeWindow(ctx, wrapped, req, 1<<20)
	require.NoError(t, err)
	require.Nil(t, window)
}

func TestPackedEdgeWindowPinsBodiesAndDefersToWriteAndVisibilityOwners(t *testing.T) {
	db := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	scope := NewNamespacedEngine(db, "test")
	seedRelDatabase(t, scope, relEdge("one", "x", "y", "R", map[string]any{"note": "before"}))
	ctx := t.Context()
	req := AdjacentEdgeRead{Direction: AdjacentOutgoing, Types: []string{"R"}, ReadPolicy: SnapshotEdgeMatch}
	window, err := OpenPackedEdgeWindow(ctx, scope, req, 1<<20)
	require.NoError(t, err)
	require.NotNil(t, window)
	t.Cleanup(window.Close)

	before, valid, err := ReadGraphMutationVersion(scope)
	require.NoError(t, err)
	require.True(t, valid)
	bufferedWrite(t, db, func(tx *BadgerTransaction) error {
		return tx.UpdateEdge(ctx, EdgeUpdateRequest{After: relEdge("test:one", "test:x", "test:y", "R", map[string]any{"note": "after"})})
	})
	after, valid, err := ReadGraphMutationVersion(scope)
	require.NoError(t, err)
	require.True(t, valid)
	require.NotEqual(t, before, after)
	rows, err := window.Source(ctx, "x")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "before", rows[0].Properties["note"])
	unavailable, err := OpenPackedEdgeWindow(ctx, scope, req, 1<<20)
	require.NoError(t, err)
	require.Nil(t, unavailable)

	window.Close()
	generations, err := db.writeBehind.rotate(ctx, true)
	require.NoError(t, err)
	require.Len(t, generations, 1)
	require.NoError(t, db.replayWriteBehind(generations[0]))
	db.writeBehind.removeDrained(generations[0])
	window, err = OpenPackedEdgeWindow(ctx, scope, req, 1<<20)
	require.NoError(t, err)
	require.NotNil(t, window)
	t.Cleanup(window.Close)
	rows, err = window.Source(ctx, "x")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "after", rows[0].Properties["note"])

	require.NoError(t, db.SetManualSuppression(ctx, StoredEntityEdgeKind, "test:one", true))
	require.False(t, window.Available())
	unavailable, err = OpenPackedEdgeWindow(ctx, scope, req, 1<<20)
	require.NoError(t, err)
	require.Nil(t, unavailable)
}

func TestPackedEdgeWindowPropertyMapsAreReusedOnlyBetweenBorrowingWindows(t *testing.T) {
	db := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	scope := NewNamespacedEngine(db, "test")
	wide := map[string]any{"a": int64(1), "b": int64(2), "c": int64(3), "d": int64(4),
		"e": int64(5), "f": int64(6), "g": int64(7), "h": int64(8), "i": int64(9)}
	seedRelDatabase(t, scope,
		relEdge("one", "x", "y", "R", map[string]any{"first": []int64{4}}),
		relEdge("two", "y", "p", "R", map[string]any{"second": int64(7)}),
		relEdge("wide", "p", "x", "R", wide),
		relEdge("payload", "q", "x", "R", map[string]any{"value": strings.Repeat("p", 1024)}))
	req := AdjacentEdgeRead{Direction: AdjacentOutgoing, Types: []string{"R"}, ReadPolicy: SnapshotEdgeMatch}
	window, err := OpenPackedEdgeWindow(t.Context(), scope, req, 1<<20)
	require.NoError(t, err)
	require.NotNil(t, window)
	t.Cleanup(window.Close)

	read := func(id NodeID) map[string]any {
		edges, err := window.Source(t.Context(), id)
		require.NoError(t, err)
		require.Len(t, edges, 1)
		return edges[0].Properties
	}
	owned := read("x")
	window.ReusePropertyMaps()
	first, second, detached, payload := read("x"), read("y"), read("p"), read("q")
	literal := first["first"]
	require.Equal(t, []int64{4}, literal)
	require.Equal(t, map[string]any{"second": int64(7)}, second)
	window.ReusePropertyMaps()
	require.Empty(t, first)
	require.Empty(t, second)
	require.Equal(t, wide, detached)
	require.Equal(t, strings.Repeat("p", 1024), payload["value"])
	require.Equal(t, []int64{4}, literal)
	require.Equal(t, map[string]any{"second": int64(7)}, read("y"))
	require.Equal(t, map[string]any{"second": int64(7)}, first)
	require.Equal(t, []int64{4}, owned["first"])
}
