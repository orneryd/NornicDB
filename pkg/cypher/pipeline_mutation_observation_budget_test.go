package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Local-subquery source identity retention is transaction work too: an otherwise
// small scalar COUNT must not retain an unaccounted graph-sized observation set.
func TestMutationObservationCaptureRespectsTransactionMemoryLimit(t *testing.T) {
	resetTransactionMemory(t)
	executor := newTransactionMemoryExecutor(t)
	ctx := t.Context()
	_, err := executor.Execute(ctx, "UNWIND range(1,300) AS i CREATE (:CaptureBudgetSource {k:1,x:0})", nil)
	require.NoError(t, err)
	query := "WITH COUNT { MATCH (n:CaptureBudgetSource {k:1}) WHERE n.x=0 } AS total CREATE (:CaptureBudgetTarget {total:total})"
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 32 << 10})
	_, err = executor.Execute(ctx, query, nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	requirePoolsEmpty(t, "nornic")
	ConfigureTransactionMemory(0, TransactionMemoryLimits{})
	result, err := executor.Execute(ctx, "MATCH (n:CaptureBudgetTarget) RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows, "a refused capture must not publish its mutation")
	_, err = executor.Execute(ctx, query, nil)
	require.NoError(t, err, "a fresh unlimited retry must not retain the refused capture")
	result, err = executor.Execute(ctx, "MATCH (n:CaptureBudgetTarget) RETURN n.total", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(300)}}, result.Rows)
}
