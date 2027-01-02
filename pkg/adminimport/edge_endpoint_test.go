package adminimport

import (
	"os"
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestCSVRelationshipEndpoints(t *testing.T) {
	ctx := t.Context()
	for _, reverse := range []bool{false, true} {
		base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
		g := storage.NewNamespacedEngine(base, "db")
		_, err := g.CreateNode(ctx, &storage.Node{ID: "a"})
		require.NoError(t, err)
		require.NoError(t, g.CreateEdge(ctx, &storage.Edge{ID: "r", StartNode: "a", EndNode: "a", Type: "R"}))
		from, to := storage.EdgeEndpointID("r"), storage.NodeID("a")
		if reverse {
			from, to = to, from
		}
		require.NoError(t, g.CreateEdge(ctx, &storage.Edge{ID: "l", StartNode: from, EndNode: to, Type: "L"}))
		t.Run("export", func(t *testing.T) {
			dir := t.TempDir()
			require.ErrorContains(t, ExportNeo4jCSV(g, Neo4jCSVExportOptions{OutputDir: dir}), "native")
			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, files)
		})
		t.Run("prior export", func(t *testing.T) {
			dir := t.TempDir()
			nodes, rels := filepath.Join(dir, "nodes.csv"), filepath.Join(dir, "rels.csv")
			require.NoError(t, os.WriteFile(nodes, []byte(":ID,:LABEL\na,N\n"), 0600))
			require.NoError(t, os.WriteFile(rels, []byte(":ID,:START_ID,:END_ID,:TYPE\nr,a,a,R\nl,"+string(from)+","+string(to)+",L\n"), 0600))
			_, err := ImportFull(ctx, base, Options{DatabaseName: "restored", DataDir: dir, NodeSources: []string{nodes}, RelSources: []string{rels}, SkipBadRelationships: true})
			require.ErrorContains(t, err, "native")
		})
	}
}

func TestReservedEndpointNodeIDs(t *testing.T) {
	base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	g := storage.NewNamespacedEngine(base, "db")
	for _, id := range []storage.NodeID{"\x00rel/r", "other:\x00rel/r"} {
		_, err := g.CreateNode(t.Context(), &storage.Node{ID: id})
		require.ErrorIs(t, err, storage.ErrInvalidID)
		require.ErrorIs(t, g.BulkCreateNodes(t.Context(), []*storage.Node{{ID: id}}), storage.ErrInvalidID)
	}
	_, err := g.CreateNode(t.Context(), &storage.Node{ID: "other:rel/r"})
	require.NoError(t, err)
}
