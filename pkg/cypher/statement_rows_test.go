package cypher

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The rows that SKIP leaves out are not kept by the read that ends with its window.
func TestSkippedNodesAreNotKept(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 80)
	window := rowWindow{skip: 75, limit: 5}
	nodes, err := exec.collectWindowNodes(t.Context(), &window, nil, []string{"Item"}, nil, "n", "", atMost(80), nil)
	require.NoError(t, err)
	require.Len(t, nodes, 5)
	require.Equal(t, rowWindow{limit: 5}, window)
	for query, rows := range map[string]int{
		"MATCH (n:Item) RETURN n.k AS k SKIP 75 LIMIT 5":   5,
		"MATCH (n:Item) RETURN n.k AS k SKIP 78 LIMIT 5":   2,
		"MATCH (n:Item) RETURN n.k AS k SKIP 90 LIMIT 5":   0,
		"MATCH (n:Item) RETURN n SKIP 75 LIMIT 5":          5,
		"MATCH (n:Item) RETURN n.k + 0 AS k SKIP 75":       5,
		"MATCH (n:Item) RETURN n.k AS k SKIP 5 LIMIT 1001": 75,
	} {
		result, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err, query)
		require.Len(t, result.Rows, rows, query)
	}
}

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

// The rows of an UNWIND after a MATCH, as Neo4j 5.26 returns them, in and outside an
// explicit transaction.
func TestMatchThenUnwindRows(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  string
		made  int64
	}{
		{"MATCH (n:Item) UNWIND [n.k, n.k + 1] AS j UNWIND [j, j + 1] AS k RETURN n.k, j, k SKIP 3 LIMIT 7", "[[0 1 2] [1 1 1] [1 1 2] [1 2 2] [1 2 3] [2 2 2] [2 2 3]]", 0},
		{"MATCH (n:Item) UNWIND [n.k, n.k + 1] AS j WITH j ORDER BY j DESC SKIP 1 LIMIT 4 WHERE j > 4 RETURN j", "[[5] [5]]", 0},
		{"MATCH (n:Item) UNWIND [n.k, n.k + 1] AS j RETURN j, count(*) AS c ORDER BY j", "[[0 1] [1 2] [2 2] [3 2] [4 2] [5 2] [6 1]]", 0},
		{"MATCH (n:Item) UNWIND [n.k, n.k + 1] AS j RETURN 1 / (j - 0) AS v SKIP 1 LIMIT 4", "[[1] [1] [0] [0]]", 0},
		{"MATCH (n:Item) UNWIND [n.k, n.k + 1] AS j CREATE (:Made {k: j}) RETURN j SKIP 2 LIMIT 3", "[[1] [2] [2]]", 12},
		{"MATCH (n:Item) UNWIND [n.k] AS j SET n.x = j RETURN n.k AS k ORDER BY k", "[[0] [1] [2] [3] [4] [5]]", 0},
		{"MATCH (n:Item) UNWIND [n.k] AS j WITH j LIMIT 0 RETURN j", "[]", 0},
		{"MATCH (n:Item) UNWIND [] AS j RETURN count(*) AS c", "[[0]]", 0},
		{"PROFILE MATCH (n:Item) UNWIND [n.k, n.k + 1] AS j RETURN j, count(*) AS c ORDER BY j", "[[0 1] [1 2] [2 2] [3 2] [4 2] [5 2] [6 1]]", 0},
	} {
		for _, explicit := range []bool{false, true} {
			exec, _ := newStreamTestExecutor(t, 6)
			if explicit {
				_, err := exec.Execute(t.Context(), "BEGIN", nil)
				require.NoError(t, err)
			}
			result, err := exec.Execute(t.Context(), tc.query, nil)
			require.NoError(t, err, tc.query)
			require.Equal(t, tc.want, fmt.Sprint(result.Rows), tc.query)
			made, err := exec.Execute(t.Context(), "MATCH (n:Made) RETURN count(*) AS c", nil)
			require.NoError(t, err)
			require.Equal(t, tc.made, made.Rows[0][0], tc.query)
		}
	}
}
