package cypher

import (
	"testing"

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
