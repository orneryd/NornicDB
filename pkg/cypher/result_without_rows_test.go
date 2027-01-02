package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// A grouped aggregate over no rows makes no group. Its result has an empty list of rows, not
// none, for one who asks for the result and for one who takes the rows as they are made.
func TestAggregateWithoutGroupsHasAnEmptyList(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	_, err := exec.Execute(t.Context(), "UNWIND range(1, 3) AS i CREATE (:V {q: i, g: i % 2})", nil)
	require.NoError(t, err)
	for _, statement := range []string{
		"MATCH (n:None) RETURN n.q AS q, count(*) AS c", "MATCH (n:None) RETURN *, count(*) AS c", "MATCH (n:None) RETURN n.q AS q, count(*) AS c LIMIT 5", "MATCH (n:None) RETURN n.q AS q, count(*) AS c SKIP 1",
		"MATCH (n:None) RETURN DISTINCT n.q AS q, count(*) AS c", "MATCH (n:None) RETURN n.q AS q, count(*) AS c ORDER BY c", "MATCH (n:V) WHERE n.q > 3 OPTIONAL MATCH (n)-->(m) RETURN n.q AS q, count(m) AS c", "UNWIND [] AS x RETURN x, collect(x) AS l",
		"CALL { MATCH (n:None) RETURN n.q AS q, count(*) AS c } RETURN q, c", "MATCH (n:None) WITH n.q AS q, count(*) AS c RETURN q, c", "MATCH (n:V) RETURN n.g AS g, count(*) AS c LIMIT 0", "MATCH (n:None) RETURN n.q AS q",
	} {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Equal(t, [][]interface{}{}, result.Rows, statement)
		run := executeStreamed(t.Context(), exec, statement, 10)
		<-run.stream.Done()
		require.NoError(t, run.err, statement)
		require.False(t, run.stream.streamed(), statement)
		require.Equal(t, [][]interface{}{}, run.result.Rows, "taken as they are made: %s", statement)
	}
}
