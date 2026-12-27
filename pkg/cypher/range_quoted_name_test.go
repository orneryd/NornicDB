package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// range in back quotes is the same function and builds no list either.
func TestQuotedRangeNameReadsTheSequence(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(32 << 10))})
	executor := newTransactionMemoryExecutor(t)
	for query, want := range map[string]interface{}{
		"UNWIND `range`(1, 2048) AS x WITH x WHERE x = 1 RETURN x AS n": int64(1),
		"UNWIND `RANGE`(1, 2048) AS x WITH x WHERE x = 1 RETURN x AS n": int64(1),
		"RETURN size(`range`(1, 2048)) AS n":                            int64(2048),
		"RETURN size((`range` (1, 2048))) AS n":                         int64(2048),
		"RETURN `range`(1, 2048)[-1] AS n":                              int64(2048),
		"RETURN reduce(s = 0, x IN `range`(1, 2048) | s + 1) AS n":      int64(2048),
		"WITH [7, 8] AS `range` RETURN size(`range`) AS n":              int64(2),
		"WITH [7, 8] AS `range` UNWIND `range` AS x RETURN sum(x) AS n": int64(15),
	} {
		result, err := executor.Execute(t.Context(), query, nil)
		require.NoError(t, err, query)
		require.Equal(t, [][]interface{}{{want}}, result.Rows, query)
	}
}
