package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-306. A function whose result Neo4j types as several numeric
// alternatives (abs() is "Float or Integer") is a numeric operand of +: it
// adds to a number, joins a string and can be a string's right operand. The
// reported reproduction and its short forms run on both parsers; the
// controls keep null propagation, the reordered operand, another fixed
// numeric result, and the existing type rejections.
func TestN152306AbsAdditionOperand(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(
			storage.NewNamespacedEngine(newTestMemoryEngine(t), "n152_306"),
			QueryCachePolicy{MaxEntries: 0},
		)
		for _, tc := range []struct {
			name    string
			query   string
			columns []string
			rows    [][]interface{}
			code    string
			message string
		}{
			{
				name:    "reported reproduction",
				query:   "RETURN size(toString(4)) AS c0, [abs(toInteger(-0.0)) + 'a', 'ab'] AS c1",
				columns: []string{"c0", "c1"},
				rows:    [][]interface{}{{int64(1), []interface{}{"0a", "ab"}}},
			},
			{
				name:    "abs plus integer",
				query:   "RETURN abs(1) + 1 AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{int64(2)}},
			},
			{
				name:    "abs plus float",
				query:   "RETURN abs(-1) + 1.5 AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{float64(2.5)}},
			},
			{
				name:    "abs plus string",
				query:   "RETURN abs(1) + 'a' AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{"1a"}},
			},
			{
				name:    "abs plus abs",
				query:   "RETURN abs(-1) + abs(2) AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{int64(3)}},
			},
			{
				name:    "string plus abs control",
				query:   "RETURN 'a' + abs(1) AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{"a1"}},
			},
			{
				name:    "sign plus string control",
				query:   "RETURN sign(1) + 'a' AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{"1a"}},
			},
			{
				name:    "abs plus null boundary",
				query:   "RETURN abs(1) + null AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{nil}},
			},
			{
				name:    "null plus abs boundary",
				query:   "RETURN null + abs(1) AS v",
				columns: []string{"v"},
				rows:    [][]interface{}{{nil}},
			},
			{
				name:    "invalid abs argument rejected",
				query:   "RETURN abs('a') AS v",
				code:    "Neo.ClientError.Statement.SyntaxError",
				message: "Type mismatch: expected Float or Integer but was String",
			},
			{
				name:    "abs plus boolean rejected",
				query:   "RETURN abs(1) + true AS v",
				code:    "Neo.ClientError.Statement.SyntaxError",
				message: "Type mismatch: expected Float, Integer, String or List<T> but was Boolean",
			},
			{
				name:    "abs result keeps its union type",
				query:   "UNWIND [] AS s RETURN 1 IN abs(-1) AS v",
				code:    "Neo.ClientError.Statement.SyntaxError",
				message: "Type mismatch: expected List<T> but was Float or Integer",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				result, err := exec.Execute(t.Context(), tc.query, nil)
				if tc.code != "" {
					requireStatusCode(t, err, tc.code)
					require.Contains(t, err.Error(), tc.message, tc.query)
					return
				}
				require.NoError(t, err, tc.query)
				require.Equal(t, tc.columns, result.Columns, tc.query)
				require.Equal(t, tc.rows, result.Rows, tc.query)
			})
		}
	})
}
