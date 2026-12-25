package cypher

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// The memory a write over a label takes for its dependencies grows with its nodes,
// not with their square (N152-1095).
func TestWriteOverALabelStaysWithinItsMemory(t *testing.T) {
	const nodes = 1500
	for _, write := range []string{
		"MATCH (n:T) SET n.y = 1 RETURN count(n)",
		"MATCH (n:T) WITH count(n) AS c MATCH (m:M) SET m.c = c RETURN m.c",
		"MATCH (n:T) CREATE (:Out {id: n.id}) RETURN count(n)",
		"MATCH (n:T) REMOVE n.x RETURN count(n)",
	} {
		t.Run(write, func(t *testing.T) {
			resetTransactionMemory(t)
			engine := newTransactionMemoryEngine(t)
			executor := NewStorageExecutor(engine)
			for _, setup := range []string{"CREATE (:M)", fmt.Sprintf("UNWIND range(1, %d) AS i CREATE (:T {id: i, x: 0})", nodes)} {
				_, err := executor.Execute(t.Context(), setup, nil)
				require.NoError(t, err)
			}
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 32 << 20})
			result, err := executor.Execute(t.Context(), write, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(nodes)}}, result.Rows)
		})
	}
}
