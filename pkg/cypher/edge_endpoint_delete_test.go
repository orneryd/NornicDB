package cypher

import (
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipEndpointDetachOrder(t *testing.T) {
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			previous := config.GetParserType()
			config.SetParserType(parser)
			t.Cleanup(func() { config.SetParserType(previous) })
			ctx := t.Context()
			db := newTestMemoryEngine(t)
			const seed = "CREATE (x:N {rank:2})-[a:A]->(:N {rank:4}), (z:N {rank:3}), (w:N {rank:1}) CREATE [a]-[l:L]->(z) CREATE [l]-[:O]->(w)"
			g := storage.NewNamespacedEngine(db, "db")
			exec := NewStorageExecutor(g)
			// w first reaches O as a node incident edge. x next requires
			// both O and L to be removed before its cascade deletes A.
			for _, query := range []string{"MATCH (n:N) WITH n ORDER BY n.rank DETACH DELETE n", "MATCH (n) DETACH DELETE n"} {
				_, err := exec.Execute(ctx, seed, nil)
				require.NoError(t, err)
				result, err := exec.Execute(ctx, query, nil)
				require.NoError(t, err, query)
				require.EqualValues(t, 4, result.Stats.NodesDeleted)
				require.EqualValues(t, 3, result.Stats.RelationshipsDeleted)
				count, err := g.EdgeCount(ctx)
				require.NoError(t, err)
				require.Zero(t, count)
			}

			// A fresh namespace has no published links. The cascade must also
			// find links staged earlier in this same transaction.
			fresh := storage.NewNamespacedEngine(db, "staged")
			staged, err := NewStorageExecutor(fresh).Execute(ctx, seed+" WITH x DETACH DELETE x", nil)
			require.NoError(t, err)
			require.EqualValues(t, 1, staged.Stats.NodesDeleted)
			require.EqualValues(t, 3, staged.Stats.RelationshipsDeleted)
			edges, err := fresh.EdgeCount(ctx)
			require.NoError(t, err)
			require.Zero(t, edges)
			nodes, err := fresh.NodeCount(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 3, nodes)
		})
	}
}

func BenchmarkDetachDeleteOrdinary(b *testing.B) {
	ctx := b.Context()
	b.ReportAllocs()
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		db := fixtureowner.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		g := storage.NewNamespacedEngine(db, "db")
		exec := NewStorageExecutor(g)
		nodes := make([]*storage.Node, 1800)
		for j := range nodes {
			nodes[j] = &storage.Node{ID: storage.NodeID(fmt.Sprint(j)), Labels: []string{"N"}}
		}
		require.NoError(b, g.BulkCreateNodes(ctx, nodes))
		edges := make([]*storage.Edge, 7400)
		for j := range edges {
			edges[j] = &storage.Edge{ID: storage.EdgeID(fmt.Sprint(j)), StartNode: nodes[j%len(nodes)].ID, EndNode: nodes[(j+j/len(nodes)+1)%len(nodes)].ID, Type: "T"}
		}
		require.NoError(b, g.BulkCreateEdges(ctx, edges))
		b.StartTimer()
		result, err := exec.Execute(ctx, "MATCH (n) DETACH DELETE n", nil)
		b.StopTimer()
		require.NoError(b, err)
		require.EqualValues(b, len(nodes), result.Stats.NodesDeleted)
		require.EqualValues(b, len(edges), result.Stats.RelationshipsDeleted)
		require.NoError(b, db.Close())
	}
}
