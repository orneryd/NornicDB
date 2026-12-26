package storage

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// A commit without a prepared image counts through the same operations.
func TestCountOnlyCaptureOfAnUnpreparedCommitNamesItsOperations(t *testing.T) {
	fixture := newStoredEntityCaptureFixture(t)
	old, err := fixture.engine.GetNode(t.Context(), "test:a")
	require.NoError(t, err)
	operations := []Operation{
		{Type: OpUpdateNode, NodeID: "test:a", Node: fixture.updated, OldNode: old},
		{Type: OpUpdateEdge, EdgeID: "test:r", Edge: fixture.storedEdge, OldEdge: fixture.storedEdge},
	}
	changes, err := fixture.engine.captureStoredEntityChanges(t.Context(), storedEntityCapture{keys: fixture.entityKeys, before: fixture.before, after: fixture.after, operations: operations, countsOnly: true})
	require.NoError(t, err)
	require.Len(t, changes, 2)
	require.Same(t, old, changes[0].BeforeNode)
	require.Same(t, fixture.updated, changes[0].AfterNode)
	require.Same(t, fixture.storedEdge, changes[1].BeforeEdge)
	require.Same(t, fixture.storedEdge, changes[1].AfterEdge)

	for _, buffered := range []bool{false, true} {
		engine := keptStateFixture(t, buffered)
		var nodes, edges atomic.Int64
		require.NoError(t, engine.InitializeStoredEntityObserver("test", func(s StoredEntitySnapshot) (StoredEntityObserver, error) {
			return s.ObserveCounts(func(_ string, n, e int64) (func(), error) { return func() { nodes.Add(n); edges.Add(e) }, nil }), nil
		}, nil))
		_, err := engine.CreateNode(t.Context(), &Node{ID: "test:direct", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "d"}})
		require.NoError(t, err)
		require.NoError(t, engine.CreateEdge(t.Context(), testEdge("test:direct-edge", "test:direct", "test:held", "R")))
		require.EqualValues(t, 1, nodes.Load())
		require.EqualValues(t, 1, edges.Load())
		tx := keptStateBegin(t, engine)
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u1", "v": int64(3)}}}))
		require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:direct", CascadeEdges))
		require.NoError(t, tx.Commit())
		require.Zero(t, nodes.Load())
		require.Zero(t, edges.Load())
	}
}
