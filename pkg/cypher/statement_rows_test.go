package cypher

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// RETURN * has the columns of the statement also when no row is left, or none was there.
func TestStarColumnsWithoutRows(t *testing.T) {
	for _, window := range []string{" LIMIT 0", " SKIP 9", " SKIP 5000 LIMIT 1", ""} {
		for query, columns := range map[string][]string{
			"CREATE (n:Made {k: 1}) RETURN *":                              {"n"},
			"CREATE (n:Made {k: 1}) SET n.k = 2 RETURN *":                  {"n"},
			"CREATE (n:Made {k: 1}) RETURN *, n.k AS k":                    {"n", "k"},
			"CREATE (n:Made {k: 1}) RETURN *, 10 / n.k AS v":               {"n", "v"},
			"CREATE (n:Made) SET n.k = 1 RETURN *, 10 / n.k AS v":          {"n", "v"},
			"MATCH (x:Missing) CREATE (n:Made) RETURN *":                   {"n", "x"},
			"MATCH (x:Missing) CREATE (n:Made) RETURN *, 1 AS v":           {"n", "x", "v"},
			"UNWIND [] AS i CREATE (n:Made {k: i}) RETURN *":               {"i", "n"},
			"MATCH (x:Missing) MERGE (n:Made {k: 1}) RETURN *":             {"n", "x"},
			"MATCH (x:Missing) SET x.k = 1 RETURN *":                       {"x"},
			"MATCH (x:Missing) RETURN *":                                   {"x"},
			"CREATE (n:Made {k: 1})-[r:TO]->(m:Other) RETURN *":            {"m", "n", "r"},
			"MATCH (n:Item) RETURN *":                                      {"n"},
			"UNWIND [1, 2] AS i RETURN *":                                  {"i"},
			"UNWIND [1, 2] AS i CREATE (n:Made {k: i}) RETURN *":           {"i", "n"},
			"MERGE (n:Made {k: 7}) RETURN *":                               {"n"},
			"MATCH (n:Item) WITH n, n.k AS k RETURN *, k + 1 AS next":      {"k", "n", "next"},
			"MATCH (n:Item) CALL (n) { RETURN n.k AS k } RETURN *":         {"k", "n"},
			"MATCH (n:Item) WITH n.k AS k, count(*) AS c RETURN *, c AS d": {"c", "k", "d"},
		} {
			exec, _ := newStreamTestExecutor(t, 2)
			result, err := exec.Execute(t.Context(), query+window, nil)
			require.NoError(t, err, query+window)
			require.Equal(t, columns, result.Columns, query+window)
			if window != "" {
				require.Empty(t, result.Rows, query+window)
			}
			if strings.HasPrefix(query, "CREATE") {
				made, err := exec.Execute(t.Context(), "MATCH (n:Made) RETURN count(*) AS c", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(1)}}, made.Rows, query+window)
			}
		}
	}
}
