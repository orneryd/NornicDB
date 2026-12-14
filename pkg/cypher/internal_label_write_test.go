package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestReservedNodeLabelWrites(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		ctx := t.Context()
		for _, query := range []string{
			"CREATE (:_Migrated {id:1})",
			"CREATE (:Visible)-[:_REL]->(:Other:`_Migrated`)",
			"MERGE (:_Migrated {id:1})",
			"MERGE (:Visible)-[:_REL]->(:_Migrated)",
			"UNWIND [1,2] AS id CREATE (:Visible:_Migrated {id:id})",
			"MATCH (n:Keep) SET n:More:_Migrated",
			"MERGE (n:Keep {id:1}) ON MATCH SET n:_Migrated",
			"MERGE (n:New) ON CREATE SET n:_Migrated",
			"CYPHER 25 MATCH (n:Keep) SET n:$(\"_Migrated\")",
			"CYPHER 25 CREATE (:$(\"_Migrated\"))",
		} {
			t.Run(query, func(t *testing.T) {
				store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "nornic")
				exec := NewStorageExecutor(store)
				_, err := exec.Execute(ctx, "CREATE (:Keep {id:1})", nil)
				require.NoError(t, err)
				_, err = exec.Execute(ctx, query, nil)
				require.ErrorContains(t, err, "reserved")
				requireStatusCode(t, err, "Neo.ClientError.Statement.SemanticError")
				for _, label := range []string{"_Migrated", "Visible", "New", "More"} {
					nodes, err := store.GetNodesByLabel(ctx, label)
					require.NoError(t, err)
					require.Empty(t, nodes, label)
				}
				nodes, err := store.GetNodesByLabel(ctx, "Keep")
				require.NoError(t, err)
				require.Len(t, nodes, 1)
				require.Equal(t, []string{"Keep"}, nodes[0].Labels)
			})
		}
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "nornic"))
		_, err := exec.Execute(ctx, "CREATE (:Neo4jMigrated {_neo4j_id:1})-[:_REL]->(:Neo4jMigrated {_neo4j_id:2})", nil)
		require.NoError(t, err)
		res, err := exec.Execute(ctx, "MATCH (n:Neo4jMigrated)-[:_REL]->(m) RETURN n._neo4j_id, m._neo4j_id", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(1), int64(2)}}, res.Rows)
	})
}

// seedInternalGraph uses the fixture pattern to build nodes and edges, then
// writes through storage like the internal catalog owners. No public Cypher
// write needs permission to create these records.
func seedInternalGraph(t *testing.T, ctx context.Context, exec *StorageExecutor, pattern string, nodes map[string]*storage.Node) map[string]*storage.Node {
	t.Helper()
	if nodes == nil {
		nodes = make(map[string]*storage.Node)
	}
	plan := acquireCreatePlan()
	defer plan.release()
	_, err := exec.planCreatePatterns(ctx, pattern, nodes, make(map[string]*storage.Edge), plan)
	require.NoError(t, err)
	store := exec.getStorage(ctx)
	for _, node := range plan.nodes {
		_, err = store.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	for _, edge := range plan.edges {
		require.NoError(t, store.CreateEdge(ctx, edge))
	}
	return nodes
}
