package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Once a transaction has changed a node and read its relationships, it reads
// the nodes at their other end as last committed: along the relationships, by
// key, through a scan of the label and as the target of MERGE (N152-1049).
func TestNeighboursOfAWrittenNodeAreFoundAsLastCommitted(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "neighbours")
	peer, exec := NewStorageExecutor(store), NewStorageExecutor(store)
	run := func(executor *StorageExecutor, query string) [][]any {
		t.Helper()
		result, err := executor.Execute(t.Context(), query, nil)
		require.NoError(t, err, query)
		return result.Rows
	}
	run(peer, "CREATE INDEX thing_id FOR (n:Thing) ON (n.id)")
	run(peer, "CREATE INDEX thing_a_b FOR (n:Thing) ON (n.a, n.b)")
	run(peer, "CREATE (h:Hub {id: 1}) WITH h UNWIND range(2, 5) AS i CREATE (h)-[:KNOWS]->(:Thing {id: i, a: i, b: i, name: 'old'})")
	run(peer, "UNWIND range(6, 40) AS i CREATE (:Thing {id: i, a: i, b: i, name: 'old'})")
	run(exec, "BEGIN")
	t.Cleanup(func() { _, _ = exec.Execute(context.Background(), "ROLLBACK", nil) })
	run(exec, "MATCH (h:Hub {id: 1}) RETURN h.id")
	run(peer, "CREATE (:Another)")
	run(exec, "MATCH (h:Hub {id: 1}) SET h.seen = true")
	const neighbours = "MATCH (:Hub {id: 1})-[:KNOWS]->(t:Thing) RETURN t.id ORDER BY t.id"
	require.Equal(t, [][]any{{int64(2)}, {int64(3)}, {int64(4)}, {int64(5)}}, run(exec, neighbours))

	run(peer, "MATCH (t:Thing) WHERE t.id IN [2, 30] SET t.id = t.id * 100, t.a = t.a * 100, t.name = 'new'")
	run(peer, "MATCH (t:Thing {id: 3}) DETACH DELETE t")
	require.Equal(t, [][]any{{int64(4)}, {int64(5)}, {int64(200)}}, run(exec, neighbours), "what the transaction reads along the relationships")
	for query, want := range map[string]int64{
		"MATCH (t:Thing {id: 200}) RETURN count(t)":                     1,
		"MATCH (t:Thing {id: 2}) RETURN count(t)":                       0,
		"MATCH (t:Thing {id: 3}) RETURN count(t)":                       0,
		"MATCH (t:Thing {id: 4}) RETURN count(t)":                       1,
		"MATCH (t:Thing {id: 30}) RETURN count(t)":                      1, // no neighbour: as of BEGIN
		"MATCH (t:Thing {id: 3000}) RETURN count(t)":                    0,
		"MATCH (t:Thing {a: 200, b: 2}) RETURN count(t)":                1,
		"MATCH (t:Thing {a: 2}) RETURN count(t)":                        0,
		"MATCH (t:Thing) WHERE t.name = 'new' RETURN count(t)":          1,
		"MATCH (t:Thing) WHERE t.name = 'old' RETURN count(t)":          37,
		"MATCH (t:Thing) WHERE t.name STARTS WITH 'n' RETURN max(t.id)": 200,
	} {
		require.Equal(t, [][]any{{want}}, run(exec, query), query)
	}
	require.Equal(t, [][]any{{"new"}}, run(exec, "MERGE (t:Thing {id: 200}) ON CREATE SET t.name = 'created' RETURN t.name"))
	run(exec, "MATCH (t:Thing {id: 200}) SET t.found = true")
	run(exec, "COMMIT")
	require.Equal(t, [][]any{{int64(200), "new", true}}, run(peer, "MATCH (t:Thing) WHERE t.id = 200 RETURN t.id, t.name, t.found"))
}
