package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Names of variables and parameters that differ by case are different names, also in the
// ways that take a whole batch of an UNWIND at once.
func TestNamesThatDifferByCaseAreDifferent(t *testing.T) {
	rows := func(ids ...string) []any {
		list := make([]any, len(ids))
		for index, id := range ids {
			list[index] = map[string]any{"id": id, "next": id + "'"}
		}
		return list
	}
	for _, tc := range []struct {
		name, statement, ask string
		parameters           map[string]any
		want                 [][]any
	}{
		{"two parameters", "UNWIND $rows AS row MERGE (a:Left {id: row.id}) WITH $Rows AS again UNWIND again AS row MERGE (b:Right {id: row.id})",
			"MATCH (n:Right) RETURN n.id ORDER BY n.id", map[string]any{"rows": rows("1", "2"), "Rows": rows("3")}, [][]any{{"3"}}},
		{"another name for the row", "UNWIND $rows AS row MERGE (a:Left {id: row.id}) WITH $rows AS again UNWIND again AS Row MERGE (b:Right {id: Row.id})",
			"MATCH (n:Right) RETURN n.id ORDER BY n.id", map[string]any{"rows": rows("1", "2")}, [][]any{{"1"}, {"2"}}},
		{"a chain whose nodes are n and N", "UNWIND $rows AS row MATCH (root:Left {id: row.id}) MATCH (n:Left {id: row.next}) MATCH (N:Left {id: row.id}) MERGE (root)-[:TO]->(n) MERGE (n)-[:TO]->(N)",
			"MATCH (a)-[:TO]->(b) RETURN a.id, b.id ORDER BY a.id", map[string]any{"rows": rows("x")}, [][]any{{"x", "x'"}, {"x'", "x"}}},
		{"the id of the other node", "UNWIND $rows AS row MATCH (N:Left {id: row.id}) MATCH (n:Left) WHERE elementId(N) = elementId(N) AND n.id = row.next CREATE (n)-[:TO]->(N)",
			"MATCH (a)-[:TO]->(b) RETURN a.id, b.id", map[string]any{"rows": rows("x")}, [][]any{{"x'", "x"}}},
		{"a quantifier beside another name", "WITH 3 AS X RETURN any(x IN ['a'] WHERE X * 2 > 1) AS v", "", nil, [][]any{{true}}},
		{"aggregates of two nodes", "MATCH (n:Left {id: 'x'}), (N:Left) RETURN sum(size(n.id)) AS a, sum(size(N.id)) AS b ORDER BY sum(size(N.id))", "", nil, [][]any{{int64(2), int64(3)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
			_, err := exec.Execute(t.Context(), "CREATE (:Left {id: 'x'}), (:Left {id: \"x'\"})", nil)
			require.NoError(t, err)
			result, err := exec.Execute(t.Context(), tc.statement, tc.parameters)
			require.NoError(t, err)
			if tc.ask != "" {
				result, err = exec.Execute(t.Context(), tc.ask, nil)
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, result.Rows)
		})
	}
	// A batch finds a node by its ID only if the WHERE asks for the ID of that node.
	batch := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	ids, err := batch.Execute(t.Context(), "CREATE (a:Left {id: 'x'}), (b:Left {id: 'y'}) RETURN elementId(a), elementId(b)", nil)
	require.NoError(t, err)
	given := map[string]any{"rows": []any{map[string]any{"one": ids.Rows[0][0], "other": ids.Rows[0][1]}}}
	for _, tc := range []struct {
		name string
		made int64
	}{{"N", 0}, {"n", 1}} { // N is x, which has another ID
		_, err := batch.Execute(t.Context(), "UNWIND $rows AS row MATCH (N) WHERE elementId(N) = row.one MATCH (n) WHERE elementId("+tc.name+") = row.other CREATE (n)-[:TO]->(N)", given)
		require.NoError(t, err)
		require.Equal(t, tc.made == 1, batch.LastHotPathTrace().UnwindMultiMatchCreateBatch, tc.name)
		made, err := batch.Execute(t.Context(), "MATCH ()-[r:TO]->() RETURN count(r)", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{tc.made}}, made.Rows, tc.name)
	}
	exec := NewStorageExecutor(newTestMemoryEngine(t))
	for _, statement := range []string{
		"UNWIND $rows AS row MERGE (a:Left {id: row.id}) WITH $rows AS again UNWIND Again AS row MERGE (b:Right {id: row.id})",
		"UNWIND $rows AS row MATCH (a:Left {id: Row.id}) RETURN a",
		"MATCH (n:Left) CALL { WITH N RETURN 1 AS one } RETURN n",
		"MATCH (n:Left) RETURN sum(size(n.id)) AS s ORDER BY sum(size(N.id))",
	} {
		_, err := exec.Execute(t.Context(), statement, map[string]any{"rows": rows("1")})
		require.Error(t, err, statement)
	}
}
