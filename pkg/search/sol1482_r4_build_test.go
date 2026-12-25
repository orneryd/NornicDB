package search

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A refresh that was answered during a build is applied at its end, also when a newer
// one has reserved by then: with the stored state, so nothing newer is undone.
func TestSol1482R4BuildAppliesOvertakenRefresh(t *testing.T) {
	engine := newNodeSnapshotGateEngine(t)
	svc := buildWriteService(t, engine, "", "v2", nil)
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	_, err := engine.CreateNode(t.Context(), buildWriteNode("nornic:a", "snapshotword", []float32{1, 0, 0}))
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), buildWriteNode("nornic:b", "endword", []float32{0, 1, 0}))
	require.NoError(t, err)
	edge := &storage.Edge{ID: "nornic:r", Type: "REL", StartNode: "nornic:a", EndNode: "nornic:b", Properties: map[string]any{"v": []float32{1, 0, 0}}}
	require.NoError(t, engine.CreateEdge(t.Context(), edge))
	built := startGatedBuild(t, engine, svc)
	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: buildWriteNode("nornic:a", "staleword", []float32{0, 0, 1})}))
	requireReturnsDuringBuild(t, "node refresh", func() error { return svc.RefreshNode(t.Context(), "nornic:a") })
	require.NoError(t, engine.DeleteEdge(t.Context(), "nornic:r"))
	requireReturnsDuringBuild(t, "edge removal", func() error { return svc.RefreshEdge(t.Context(), "nornic:r") })
	svc.ReserveNodeMutation("nornic:a")
	svc.ReserveEdgeMutation("nornic:r")
	// The newer refresh has reserved but has not read yet. The queued removal of
	// the relationship finds it stored again and must not remove it.
	require.NoError(t, engine.CreateEdge(t.Context(), edge))
	engine.open()
	require.NoError(t, <-built)
	require.Equal(t, []string{"nornic:a"}, buildWriteSearchIDs(t, svc, "staleword"), "answered before the end of the build")
	require.Empty(t, buildWriteSearchIDs(t, svc, "snapshotword"))
	require.True(t, svc.HasRelationshipVectorEntries("REL", "v"), "the relationship is stored again")
	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: buildWriteNode("nornic:a", "finalword", []float32{0, 1, 0})}))
	require.NoError(t, svc.RefreshNode(t.Context(), "nornic:a"))
	require.NoError(t, engine.DeleteEdge(t.Context(), "nornic:r"))
	require.NoError(t, svc.RefreshEdge(t.Context(), "nornic:r"))
	require.Equal(t, []string{"nornic:a"}, buildWriteSearchIDs(t, svc, "finalword"))
	require.False(t, svc.HasRelationshipVectorEntries("REL", "v"))
	_, err = svc.Search(context.Background(), "finalword", nil, nil)
	require.NoError(t, err)
}
