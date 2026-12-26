package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// SKIP and LIMIT mean the same for every way to take the rows: whole, as HTTP
// does, and as a stream. The answers are Neo4j 5.26.30's
// (TestOpenAnswersInATransaction in pkg/bolt compares them with it).
func TestReturnWindowWithAndWithoutAStream(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 0)
	for _, tc := range []struct {
		query string
		rows  int // -1: division by zero
	}{
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 1500) AS a LIMIT 1100", 1100},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 1500) AS a LIMIT 1000", 1000},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 1500) AS a LIMIT 1500", -1},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 10) AS a SKIP 11", 1989},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 10) AS a SKIP 11 LIMIT 5", 5},
		{"UNWIND range(1, 2000) AS i RETURN *, 1 / (i - 10) AS a SKIP 11", 1989},
		{"UNWIND range(1, 2000) AS i WITH 1 / (i - 10) AS a SKIP 11 RETURN a", 1989},
		{"UNWIND range(1, 2000) AS i WITH 1 / (i - 10) AS a SKIP 11 WHERE a = 0 RETURN a", 1989},
		{"UNWIND range(1, 2000) AS i WITH *, 1 / (i - 10) AS a SKIP 11 LIMIT 3 RETURN i, a", 3},
		{"UNWIND range(1, 2000) AS i WITH 1 / (i - 1500) AS a LIMIT 1100 RETURN a", 1100},
		{"UNWIND range(1, 2000) AS i RETURN * SKIP 10 LIMIT 1100", 1100},
		{"UNWIND range(1, 20) AS i RETURN * SKIP 30", 0},
		{"UNWIND range(1, 20) AS i RETURN i LIMIT 0", 0},
		{"UNWIND range(1, 2000) AS i RETURN i % 7 AS a ORDER BY a SKIP 10 LIMIT 1100", 1100},
		{"UNWIND range(1, 2000) AS i RETURN DISTINCT i % 7 AS a SKIP 2 LIMIT 3", 3},
	} {
		result, err := exec.Execute(t.Context(), tc.query, nil)
		run := executeStreamed(t.Context(), exec, tc.query, 1000)
		rows, _ := run.stream.Next(-1)
		<-run.stream.Done()
		if tc.rows < 0 {
			require.ErrorContains(t, err, "/ by zero", tc.query)
			require.ErrorContains(t, run.err, "/ by zero", tc.query)
			continue
		}
		require.NoError(t, err, tc.query)
		require.NoError(t, run.err, tc.query)
		if run.result != nil {
			rows = append(rows, run.result.Rows...)
		}
		require.Len(t, result.Rows, tc.rows, tc.query)
		require.Equal(t, result.Rows, append([][]interface{}{}, rows...), tc.query)
		require.NotEmpty(t, result.Columns, tc.query)
	}
}

// A volatile SKIP or LIMIT is drawn once for each run of its clause.
func TestVolatileWindowIsDrawnOnce(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 0)
	for _, query := range []string{
		"UNWIND range(1, 10) AS i RETURN i SKIP toInteger(rand() * 2)",
		"UNWIND range(1, 10) AS i RETURN i ORDER BY i LIMIT 9 + toInteger(rand() * 2)",
		"UNWIND range(1, 10) AS i WITH i SKIP toInteger(rand() * 2) RETURN i",
	} {
		all := 0
		for range 400 {
			run := executeStreamed(t.Context(), exec, query, 1000)
			<-run.stream.Done()
			require.NoError(t, run.err)
			if len(run.result.Rows) == 10 {
				all++
			} else {
				require.Len(t, run.result.Rows, 9)
			}
		}
		// Six standard deviations around one half; two draws gave three quarters.
		require.InDelta(t, 200, all, 60, query)
	}
}
