package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestStoredStringSubscriptRead(t *testing.T) {
	e := NewStorageExecutor(newTestMemoryEngine(t))
	ctx := t.Context()
	node := &storage.Node{ID: "test:strings", Properties: map[string]interface{}{}}
	row := map[string]interface{}{"n": node, "i": int64(-1)}
	allocs := func(size int) float64 {
		list := make([]string, size)
		for i := range list {
			list[i] = "first"
		}
		list[size-1] = "last"
		node.Properties["words"] = list
		return testing.AllocsPerRun(10, func() {
			value, ok, err := e.evaluateRowValue(ctx, "n.words[i]", row)
			if err != nil || !ok || value != "last" {
				t.Fatalf("subscript returned %v %v %v", value, ok, err)
			}
		})
	}
	small, large := allocs(8), allocs(4096)
	require.LessOrEqual(t, large, small+2, "indexing one element must not box the entire list")
	node.Properties["words"] = []string{"a", "b", "c"}
	for expr, want := range map[string]interface{}{
		"n.words[0]": "a", "n.words[-2]": "b", "n.words[3]": nil, "n.words[-4]": nil,
		"n.words[1..]": []interface{}{"b", "c"}, "n.words": []interface{}{"a", "b", "c"},
		"[j IN range(0,2) | n.words[j]]": []interface{}{"a", "b", "c"},
		"n.missing[0]":                   nil,
	} {
		got, ok, err := e.evaluateRowValue(ctx, expr, row)
		require.NoError(t, err, expr)
		require.True(t, ok, expr)
		require.Equal(t, want, got, expr)
	}
	row["n.words"] = []string{"precomputed"}
	v, ok, err := e.evaluateRowValue(ctx, "n.words[i]", row)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "precomputed", v)
}
