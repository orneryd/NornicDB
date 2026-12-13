package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestAdminImportFullPreservesGraphAfterReopen(t *testing.T) {
	t.Setenv("NORNICDB_ENCRYPTION_MODE", "plaintext")
	fixture := t.TempDir()
	nodes := filepath.Join(fixture, "nodes.csv")
	edges := filepath.Join(fixture, "edges.csv")
	require.NoError(t, os.WriteFile(nodes, []byte(":ID,:LABEL\na,Start;Other\nb,End\nc,\n"), 0600))
	require.NoError(t, os.WriteFile(edges, []byte(":START_ID,:END_ID,:TYPE,:ID,n:int\na,b,LINK,r1,1\na,b,LINK,r2,2\na,a,LINK,r3,3\nc,a,LINK,r4,4\n"), 0600))

	for _, existing := range []bool{false, true} {
		name := "fresh store"
		if existing {
			name = "existing store"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "store")
			ctx := t.Context()
			var previousHead storage.MVCCHead
			if existing {
				base, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(path))
				require.NoError(t, err)
				_, err = base.CreateNode(ctx, &storage.Node{ID: "other:sentinel", Labels: []string{"Sentinel"}})
				require.NoError(t, err)
				_, err = base.CreateNode(ctx, &storage.Node{ID: "target:a", Labels: []string{"Previous"}})
				require.NoError(t, err)
				require.NoError(t, base.DeleteNode(ctx, "target:a"))
				previousHead, err = base.GetNodeCurrentHead(ctx, "target:a")
				require.NoError(t, err)
				require.NoError(t, base.Close())
			}

			require.NoError(t, runCapacityAdminCommand(t, path, "database", "import", "full", "target",
				"--nodes", nodes, "--relationships", edges, "--chunk-size", "1", "--build-indexes=false"))
			base, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(path))
			require.NoError(t, err)
			graph := storage.NewNamespacedEngine(base, "target")
			if existing {
				_, err = base.GetNode(ctx, "other:sentinel")
				require.NoError(t, err)
				head, err := base.GetNodeCurrentHead(ctx, "target:a")
				require.NoError(t, err)
				require.Equal(t, previousHead.FloorVersion, head.FloorVersion)
				require.Positive(t, head.Version.Compare(previousHead.Version))
			}

			count, err := graph.NodeCount(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 3, count)
			count, err = graph.EdgeCount(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 4, count)
			count, err = base.EdgeCountByTypeInNamespace(ctx, "target", "LINK")
			require.NoError(t, err)
			require.EqualValues(t, 4, count)
			count, err = base.EdgeCountByStartLabelInNamespace(ctx, "target", "Start", "LINK")
			require.NoError(t, err)
			require.EqualValues(t, 3, count)
			count, err = base.EdgeCountByEndLabelInNamespace(ctx, "target", "End", "LINK")
			require.NoError(t, err)
			require.EqualValues(t, 2, count)

			outgoing, err := graph.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: "a", Direction: storage.AdjacentOutgoing})
			require.NoError(t, err)
			require.Len(t, outgoing, 3)
			incoming, err := graph.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: "b", Direction: storage.AdjacentIncoming})
			require.NoError(t, err)
			require.Len(t, incoming, 2)
			pair, err := graph.GetEdgeBetween(ctx, "a", "b", "LINK")
			require.NoError(t, err)
			require.Contains(t, []storage.EdgeID{"r1", "r2"}, pair.ID)
			require.EqualValues(t, map[storage.EdgeID]int{"r1": 1, "r2": 2}[pair.ID], pair.Properties["n"])

			node, err := graph.GetNode(ctx, "a")
			require.NoError(t, err)
			node.Labels = []string{"Moved"}
			require.NoError(t, graph.UpdateNode(ctx, storage.NodeUpdateRequest{After: node}))
			count, err = base.EdgeCountByStartLabelInNamespace(ctx, "target", "Moved", "LINK")
			require.NoError(t, err)
			require.EqualValues(t, 3, count)
		})
	}
}

func TestAdminImportFullRejectsCollidingQualifiedIDs(t *testing.T) {
	t.Setenv("NORNICDB_ENCRYPTION_MODE", "plaintext")
	for _, fixture := range []struct {
		name, nodes, edges, chunk string
		wantNodes, wantEdges      int64
	}{
		{"node in a later chunk", ":ID\na\ntarget:a\n", "", "1", 1, 0},
		{"node in the same chunk", ":ID\na\ntarget:a\n", "", "2", 0, 0},
		{"relationship in a later chunk", ":ID\na\nb\n", ":START_ID,:END_ID,:TYPE,:ID\na,b,LINK,r\na,b,LINK,target:r\n", "1", 2, 1},
		{"relationship in the same chunk", ":ID\na\nb\n", ":START_ID,:END_ID,:TYPE,:ID\na,b,LINK,r\na,b,LINK,target:r\n", "2", 2, 0},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			dir := t.TempDir()
			nodes := filepath.Join(dir, "nodes.csv")
			require.NoError(t, os.WriteFile(nodes, []byte(fixture.nodes), 0600))
			args := []string{"database", "import", "full", "target", "--nodes", nodes, "--chunk-size", fixture.chunk, "--build-indexes=false"}
			if fixture.edges != "" {
				edges := filepath.Join(dir, "edges.csv")
				require.NoError(t, os.WriteFile(edges, []byte(fixture.edges), 0600))
				args = append(args, "--relationships", edges)
			}
			path := filepath.Join(dir, "store")
			require.ErrorIs(t, runCapacityAdminCommand(t, path, args...), storage.ErrAlreadyExists)

			base, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(path))
			require.NoError(t, err)
			graph := storage.NewNamespacedEngine(base, "target")
			nodesImported, err := graph.NodeCount(t.Context())
			require.NoError(t, err)
			require.Equal(t, fixture.wantNodes, nodesImported)
			edgesImported, err := graph.EdgeCount(t.Context())
			require.NoError(t, err)
			require.Equal(t, fixture.wantEdges, edgesImported)
		})
	}
}

func TestAdminImportFullGroupedSources(t *testing.T) {
	t.Setenv("NORNICDB_ENCRYPTION_MODE", "plaintext")
	dir := t.TempDir()
	source := func(name, content string) string {
		t.Helper()
		file := filepath.Join(dir, name+".csv")
		require.NoError(t, os.WriteFile(file, []byte(content), 0600))
		return file
	}
	people := source("people", ":ID,name:string,age:int\na,Alice,34\n") + "," + source("more", "b,Bob,29\nc,Cid,41\n")
	company := source("company", ":ID,name:string\nd,Nornic\n")
	works := source("works", ":START_ID,:END_ID,:ID,year:int\na,d,r1,2023\n") + "," + source("later", "b,d,r2,2025\n")
	knows := source("knows", ":START_ID,:END_ID,:ID\na,c,r3\n")
	path := filepath.Join(dir, "store")
	require.NoError(t, runCapacityAdminCommand(t, path, "database", "import", "full", "target", "--nodes=Person="+people, "--nodes", "Company="+company, "--relationships=WORKS_AT="+works, "--relationships", "KNOWS="+knows, "--build-indexes=false"))
	base, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(path))
	require.NoError(t, err)
	graph := storage.NewNamespacedEngine(base, "target")
	ctx := t.Context()
	count, err := graph.NodeCount(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 4, count)
	count, err = graph.EdgeCount(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, count)
	for id, label := range map[storage.NodeID]string{"a": "Person", "b": "Person", "c": "Person", "d": "Company"} {
		node, err := graph.GetNode(ctx, id)
		require.NoError(t, err)
		require.Contains(t, node.Labels, label)
		if id == "b" {
			require.Equal(t, "Bob", node.Properties["name"])
			require.EqualValues(t, 29, node.Properties["age"])
		}
	}
	edge, err := graph.GetEdgeBetween(ctx, "b", "d", "WORKS_AT")
	require.NoError(t, err)
	require.Equal(t, storage.EdgeID("r2"), edge.ID)
	require.EqualValues(t, 2025, edge.Properties["year"])
	edge, err = graph.GetEdgeBetween(ctx, "a", "c", "KNOWS")
	require.NoError(t, err)
	require.Equal(t, storage.EdgeID("r3"), edge.ID)
}
