package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestNodePatternEnvelopePreservesPropertyValidation(t *testing.T) {
	for _, verb := range []string{"CREATE", "MERGE"} {
		t.Run(verb, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "envelope"))
			ctx := t.Context()
			for _, pattern := range []string{
				"(n:Person {name:'x'",
				"(n:$({label:'Person'}.label) {name:'x'",
			} {
				_, err := exec.Execute(ctx, verb+" "+pattern, nil)
				require.Error(t, err, pattern)
				result, err := exec.Execute(ctx, "MATCH (n) RETURN count(n)", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)
			}
			result, err := exec.Execute(ctx, verb+" (n:$({label:'Person'}.label) {name:'ok'}) RETURN n.name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"ok"}}, result.Rows)
		})
	}
}
