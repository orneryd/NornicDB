package cypher

import (
	"math"
	"testing"
	"time"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/stretchr/testify/require"
)

// Classes and values as Neo4j 5.26 gives them for parameters.
func TestRangeBoundParameterTypes(t *testing.T) {
	executor := newTransactionMemoryExecutor(t)
	for _, test := range []struct {
		value interface{}
		code  string
	}{
		{[]byte{2}, "Neo.ClientError.Statement.TypeError"},
		{time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), "Neo.ClientError.Statement.SyntaxError"},
	} {
		for _, query := range []string{"RETURN range($v, 3) AS n", "RETURN size(range($v, 3)) AS n", "RETURN range(1, 3)[$v] AS n"} {
			_, err := executor.Execute(t.Context(), query, map[string]interface{}{"v": test.value})
			require.Error(t, err, query)
			code, _ := nornicerrors.Neo4jStatus(err)
			require.Equal(t, test.code, code, "%s with %T", query, test.value)
		}
	}
	for value, want := range map[float64]int64{math.Inf(1): 0, 2.7: 2, 1e300: 0} {
		result, err := executor.Execute(t.Context(), "RETURN size(range($v, 3)) AS n", map[string]interface{}{"v": value})
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{want}}, result.Rows, "%v", value)
	}
	result, err := executor.Execute(t.Context(), "RETURN size(range($v, 3)) AS n", map[string]interface{}{"v": math.NaN()})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(4)}}, result.Rows)
}
