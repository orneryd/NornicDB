package storage

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// EdgeTypeStreamer documents that a callback error stops the stream and is
// returned. Its result must not depend on whether the same edge has drained.
func TestNOR377TypeStreamReturnsVisitorSentinelForAckedAndStoredEdges(t *testing.T) {
	for _, drained := range []bool{false, true} {
		name := "acked"
		if drained {
			name = "stored"
		}
		t.Run(name, func(t *testing.T) {
			engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
			relatedEndpointNodes(t, engine)
			edge := &Edge{ID: "test:holder", Type: "LINK", StartNode: "test:a", EndNode: "test:b"}
			if drained {
				require.NoError(t, engine.CreateEdge(t.Context(), edge))
				require.Zero(t, engine.writeBehind.PendingOps())
			} else {
				relatedAckedBufferedEdge(t, engine, edge)
				require.Greater(t, engine.writeBehind.PendingOps(), 0)
			}
			baseline := engine.work.Active()
			var ids []EdgeID
			err := engine.StreamEdgesByType(t.Context(), "LINK", func(edge *Edge) error {
				ids = append(ids, edge.ID)
				return ErrIterationStopped
			})
			require.Equal(t, []EdgeID{"test:holder"}, ids)
			require.Equal(t, baseline, engine.work.Active())
			require.ErrorIs(t, err, ErrIterationStopped, "EdgeTypeStreamer promises to return the callback error")
		})
	}
}

// A typed stream must materialize each result before the storage cursor moves.
func TestTypeStreamRetainsDetachedBodiesWithinScope(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	first := strings.Repeat("alpha", 2048)
	second := strings.Repeat("beta", 2048)
	scope := NewNamespacedEngine(engine, "test")
	seedRelDatabase(t, scope,
		relEdge("first", "x", "y", "R", map[string]any{"note": first, "rank": int64(1)}),
		relEdge("second", "y", "x", "R", map[string]any{"note": second, "rank": int64(2)}),
		relEdge("different", "x", "y", "T", nil))
	seedRelDatabase(t, NewNamespacedEngine(engine, "other"),
		relEdge("first", "x", "y", "R", map[string]any{"note": "foreign"}))
	require.Zero(t, engine.writeBehind.PendingOps())

	rows := make(map[EdgeID]*Edge)
	err := StreamEdgesByType(t.Context(), scope, "R", func(edge *Edge) error {
		rows[edge.ID] = edge
		return nil
	})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, id := range []EdgeID{"first", "second"} {
		require.Contains(t, rows, id)
		require.Equal(t, "test", rows[id].Database)
	}
	require.Equal(t, NodeID("x"), rows["first"].StartNode)
	require.Equal(t, NodeID("y"), rows["second"].StartNode)
	require.Equal(t, map[string]any{"note": first, "rank": int64(1)}, rows["first"].Properties)
	require.Equal(t, map[string]any{"note": second, "rank": int64(2)}, rows["second"].Properties)
}
