package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The vector indexes know what is committed. When a transaction has deleted some of the best
// hits itself, the two vector procedures name them all the same and leave them out of the
// answer, which is that much shorter. Neo4j 5.26.30 returns the same rows for these nodes and
// relationships. So the page is not to be filled with the next ones.
func TestVectorProceduresReturnAShortPageBehindATransactionsOwnDeletions(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "hub", Labels: []string{"Hub"}})
	require.NoError(t, err)
	for i := 1; i <= 19; i++ { // 1 is the nearest
		id := fmt.Sprintf("%02d", i)
		values := func() map[string]any { return map[string]any{"id": int64(i), "place": []float32{1, float32(i)}} }
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID("n" + id), Labels: []string{"Article"}, Properties: values()})
		require.NoError(t, err)
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID("e" + id), Type: "NEXT", StartNode: "hub", EndNode: storage.NodeID("n" + id), Properties: values()}))
	}
	service := search.NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec := NewStorageExecutor(store)
	exec.SetSearchService(service)
	run := func(statement string) []any {
		t.Helper()
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		ids := []any{}
		for _, row := range result.Rows {
			ids = append(ids, row[0])
		}
		return ids
	}
	run("CREATE VECTOR INDEX nodes FOR (n:Article) ON (n.place) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}")
	run("CREATE VECTOR INDEX relationships FOR ()-[r:NEXT]-() ON (r.place) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}")
	best := []any{int64(1), int64(2), int64(3), int64(4), int64(5)}
	for name, statement := range map[string]string{
		"nodes":         "CALL db.index.vector.queryNodes('nodes', 5, [1.0, 0.0]) YIELD node RETURN node.id AS id",
		"relationships": "CALL db.index.vector.queryRelationships('relationships', 5, [1.0, 0.0]) YIELD relationship RETURN relationship.id AS id",
	} {
		for _, deleted := range []int{0, 1, 3, 5} {
			t.Run(fmt.Sprintf("%s, %d deleted", name, deleted), func(t *testing.T) {
				run("BEGIN")
				run(fmt.Sprintf("MATCH (n:Article) WHERE n.id <= %d DETACH DELETE n", deleted))
				within := run(statement)
				run("ROLLBACK")
				require.Equal(t, best[deleted:], within)
				require.Equal(t, best, run(statement), "the index has forgotten nothing")
			})
		}
	}
}
