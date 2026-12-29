package storage

import (
	"context"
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
