package cypher

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-321. Exercise the public deadline and then validate the same text
// without cancellation. A canceled validation must never poison the cache.
func TestWhereOperandCancellation(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "where_cancel"))
		query := "UNWIND [1] AS y WITH y WHERE " + strings.TrimSuffix(strings.Repeat("y = 2 OR ", 722), " OR ") + " RETURN y"
		for i := 0; i < 3; i++ {
			result, err := executeWithinCancellationBudget(t, exec, query, nil, 20*time.Millisecond)
			if err != nil {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			} else {
				require.Empty(t, result.Rows)
			}
		}
		result, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Empty(t, result.Rows)
		_, err = exec.Execute(t.Context(), "WITH 1 AS a WHERE a=1 OR  = 2 RETURN a", nil)
		require.Error(t, err)
		for _, clause := range []string{"WITH 1 AS y WHERE ", "MATCH (y) WHERE "} {
			_, err = exec.Execute(t.Context(), clause+"EXISTS { MATCH (n) WHERE n.x = 1 OR n.x = 2 } OR missing = 2 RETURN y", nil)
			require.ErrorContains(t, err, "missing")
		}
	})
}

func TestMaskedWhereOperandsHonorCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	exec := &StorageExecutor{}
	require.ErrorIs(t, exec.validateMatchWhereSimpleOperands(ctx, nil, "bad = 2"), context.Canceled)
	// The first two polls enter the wrapper and root. Cancel on the
	// recursive visit, before an invalid right operand can win.
	nested, stop := newCancelAtErrContext(3)
	defer stop()
	require.ErrorIs(t, exec.validateMatchWhereSimpleOperands(nested, nil, "1 = 1 OR missing = 2"), context.Canceled)
}
