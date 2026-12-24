package cypher

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMutationSourceAggregationRespectsTransactionMemoryLimit(t *testing.T) {
	resetTransactionMemory(t)
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	_, err := executor.Execute(ctx, "UNWIND range(1,128) AS i CREATE (:SourceBudget {x:i})", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "CREATE (:SourceBudgetTarget {copy:-1})", nil)
	require.NoError(t, err)
	query := "MATCH (n:SourceBudget), (m:SourceBudgetTarget) WITH m, sum(n.x) AS total SET m.copy=total RETURN m.copy"
	result, err := executor.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(8256)}}, result.Rows)
	_, err = executor.Execute(ctx, "MATCH (m:SourceBudgetTarget) SET m.copy=-1", nil)
	require.NoError(t, err)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 4 << 10})
	_, err = executor.Execute(ctx, query, nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	requirePoolsEmpty(t, "nornic")
	ConfigureTransactionMemory(0, TransactionMemoryLimits{})
	result, err = executor.Execute(ctx, "MATCH (m:SourceBudgetTarget) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(-1)}}, result.Rows, "a refused aggregate must not publish its SET")
}
