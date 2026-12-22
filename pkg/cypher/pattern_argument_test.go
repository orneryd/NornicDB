package cypher

import (
	"testing"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRowFunctionsWithPatternArguments(t *testing.T) {
	exec, store := perRowTestExecutor(t)
	require.NoError(t, store.BulkCreateEdges(t.Context(), []*storage.Edge{
		{ID: "r2", Type: "R", StartNode: "a", EndNode: "c"},
		{ID: "r3", Type: "R", StartNode: "b", EndNode: "c"},
		{ID: "r4", Type: "R", StartNode: "b", EndNode: "b"},
	}))
	const sorted = "apoc.coll.sort([(d)-[:R]->(c:P) | c.id])"
	const start = "MATCH (d:P {id:'a'}) "
	for _, tc := range []struct {
		query string
		want  [][]any
	}{
		{start + "WITH " + sorted + " AS ids MATCH (d:P) WHERE " + sorted + " = ids RETURN d.id ORDER BY d.id", [][]any{{"a"}, {"b"}}},
		{start + "WHERE " + sorted + " IS NULL RETURN d.id", nil},
		{start + "RETURN size(" + sorted + ") = size(['a','b']), " + sorted + " = ['a','b']", [][]any{{true, false}}},
		{start + "RETURN CASE WHEN " + sorted + " = $ids THEN d.id END", [][]any{{"a"}}},
		{start + "RETURN [" + sorted + "] = [$ids], " + sorted + " + [] = $ids", [][]any{{true, true}}},
		{start + "WHERE apoc.coll.contains([(d)-[:R]->(c) | c.id], 'b') RETURN d.id", [][]any{{"a"}}},
		{"MATCH (d:P {id:'c'}) WHERE " + sorted + " = [] RETURN d.id", [][]any{{"c"}}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			r, err := exec.Execute(t.Context(), tc.query, map[string]any{"ids": []any{"b", "c"}})
			require.NoError(t, err)
			require.Len(t, r.Rows, len(tc.want))
			for i, row := range tc.want {
				require.Equal(t, row, r.Rows[i])
			}
		})
	}
}

func TestApocSortPatternComprehensionConcatenation(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		exec, store := perRowTestExecutor(t)
		require.NoError(t, store.BulkCreateEdges(t.Context(), []*storage.Edge{
			{ID: "r2", Type: "R", StartNode: "a", EndNode: "c"},
		}))
		for _, tc := range []struct {
			name, expression string
		}{
			{"comprehension first", "[(d)-[:R]->(c:P) | c.id] + ['zz']"},
			{"literal first", "['zz'] + [(d)-[:R]->(c:P) | c.id]"},
			{"control without sort", "[(d)-[:R]->(c:P) | c.id] + ['zz']"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				expression := tc.expression
				if tc.name != "control without sort" {
					expression = "apoc.coll.sort(" + expression + ")"
				}
				result, err := exec.Execute(t.Context(),
					"MATCH (d:P) RETURN d.id AS id, "+expression+" AS ids ORDER BY id", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{
					{"a", []any{"b", "c", "zz"}},
					{"b", []any{"zz"}},
					{"c", []any{"zz"}},
				}, result.Rows)
			})
		}
		t.Run("bound comprehension control", func(t *testing.T) {
			result, err := exec.Execute(t.Context(),
				"MATCH (d:P) WITH d, [(d)-[:R]->(c:P) | c.id] AS members RETURN d.id AS id, apoc.coll.sort(members + ['zz']) AS ids ORDER BY id", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{
				{"a", []any{"b", "c", "zz"}},
				{"b", []any{"zz"}},
				{"c", []any{"zz"}},
			}, result.Rows)
		})
		t.Run("nested bare pattern remains invalid as a list operand", func(t *testing.T) {
			// Parentheses around a path pattern do not make it a list value. Only
			// the bracketed pattern comprehension above can be concatenated.
			const boundPair = "MATCH (a:P {id:'a'}), (b:P {id:'c'}) "
			control, err := exec.Execute(t.Context(), boundPair+"RETURN a.id, b.id", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"a", "c"}}, control.Rows)
			for _, expression := range []string{
				"((a)-[:R]->(b)) + ['zz']",
				"apoc.coll.sort(((a)-[:R]->(b)) + ['zz'])",
				"[(a)-[:R]->(b)] + ['zz']",
				"apoc.coll.sort([(a)-[:R]->(b)] + ['zz'])",
			} {
				_, err = exec.Execute(t.Context(), boundPair+"RETURN "+expression+" AS ids", nil)
				require.Error(t, err, expression)
				code, _ := nornicerrors.Neo4jStatus(err)
				require.Equal(t, "Neo.ClientError.Statement.SyntaxError", code, expression)
			}
		})
		t.Run("invalid sort operands keep Cypher error classes", func(t *testing.T) {
			for _, test := range []struct {
				query, status string
			}{
				{"RETURN apoc.coll.sort(1 + {a: 1}) AS ids", "Neo.ClientError.Statement.SyntaxError"},
				{"MATCH (d:P {id:'a'}) RETURN apoc.coll.sort(d.id - 1) AS ids", "Neo.ClientError.Statement.TypeError"},
			} {
				_, err := exec.Execute(t.Context(), test.query, nil)
				require.Error(t, err, test.query)
				status, _ := nornicerrors.Neo4jStatus(err)
				require.Equal(t, test.status, status, test.query)
			}
		})
	})
}
