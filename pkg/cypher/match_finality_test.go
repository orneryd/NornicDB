package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// finalReadStore holds :F with Q = 11 to 22, the first eight of them also with q = 1 to 8
// and a relationship to an :E with the negative q, and :V with q = 1 to 400 and g = h = q % 2.
func finalReadStore(t *testing.T) *StorageExecutor {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, statement := range []string{
		"UNWIND range(1, 8) AS i CREATE (:F {q: i, Q: i + 10, k: i % 2})-[:R]->(:E {q: 0 - i})", "UNWIND range(9, 12) AS i CREATE (:F {Q: i + 10, k: i % 2})",
		"UNWIND range(1, 400) AS i CREATE (:V {q: i, g: i % 2, h: i % 2})-[:S {g: i % 2}]->(:Z {v: i})",
		"CREATE INDEX FOR (n:F) ON (n.q)", "CREATE INDEX FOR (n:F) ON (n.Q)", "CREATE INDEX FOR (n:V) ON (n.q)", "CREATE INDEX FOR (n:V) ON (n.g)", "CREATE INDEX FOR (n:Z) ON (n.v)", "CREATE INDEX FOR ()-[r:S]-() ON (r.g)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return exec
}

// An index orders and bounds the rows only for the very node and property the statement names.
func TestOrderedReadNamesTheMatchedNode(t *testing.T) {
	exec := finalReadStore(t)
	one := func(values ...interface{}) (rows [][]interface{}) {
		for _, value := range values {
			if number, ok := value.(int); ok {
				value = int64(number)
			}
			rows = append(rows, []interface{}{value})
		}
		return rows
	}
	for _, test := range []struct {
		statement string
		rows      [][]interface{}
	}{
		// RETURN and WITH give the name n to a map
		{"MATCH (n:F) WHERE n.q IS NOT NULL RETURN {q: 0 - n.q} AS n ORDER BY n.q LIMIT 2", one(map[string]interface{}{"q": int64(-8)}, map[string]interface{}{"q": int64(-7)})},
		{"MATCH (n:F) WHERE n.q IS NOT NULL RETURN {q: 0 - n.q} AS n ORDER BY n.q SKIP 1 LIMIT 2", one(map[string]interface{}{"q": int64(-7)}, map[string]interface{}{"q": int64(-6)})},
		{"MATCH (n:F) WHERE n.q > 0 WITH {q: 0 - n.q} AS n ORDER BY n.q SKIP 1 LIMIT 2 RETURN n.q", one(-7, -6)},
		{"MATCH (n:F)-[:R]->(m:E) WHERE n.q > 0 WITH m AS n ORDER BY n.q LIMIT 2 RETURN n.q", one(-8, -7)},
		{"MATCH (n:F)-[:R]->(m:E) WHERE n.q > 0 RETURN m AS n, m.q AS q ORDER BY n.q LIMIT 1", nil},
		// q and Q are two properties
		{"MATCH (n:F) WHERE n.Q IS NOT NULL RETURN n.q ORDER BY n.q SKIP 7 LIMIT 3", one(8, nil, nil)},
		{"MATCH (n:F) WHERE n.Q IS NOT NULL RETURN n.q ORDER BY n.q LIMIT 10", one(1, 2, 3, 4, 5, 6, 7, 8, nil, nil)},
		{"MATCH (n:F) WHERE n.Q IS NOT NULL RETURN n.q ORDER BY n.q DESC LIMIT 5", one(nil, nil, nil, nil, 8)},
		{"MATCH (n:F) WHERE n.Q IS NOT NULL WITH n ORDER BY n.q DESC SKIP 1 LIMIT 4 WHERE n.k >= 0 RETURN n.q", one(nil, nil, nil, 8)},
		// n and N are two variables
		{"WITH {q: 3} AS N MATCH (n:F) WHERE N.q = 3 RETURN count(n)", one(12)}, {"WITH {q: 3} AS N MATCH (n:F) WHERE N.q IN [3] RETURN count(n)", one(12)}, {"WITH {q: 3} AS N MATCH (n:F) WHERE N.q > 2 RETURN count(n)", one(12)},
		{"WITH {q: 3} AS N MATCH (n:F) WHERE N.q IS NOT NULL RETURN n.q ORDER BY n.q DESC LIMIT 5", one(nil, nil, nil, nil, 8)},
	} {
		result, err := exec.Execute(t.Context(), test.statement, nil)
		require.NoError(t, err, test.statement)
		if test.rows == nil {
			require.Equal(t, int64(-8), result.Rows[0][1], test.statement)
			continue
		}
		require.Equal(t, test.rows, result.Rows, test.statement)
	}
}
