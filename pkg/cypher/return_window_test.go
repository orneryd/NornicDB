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
		{"UNWIND [1, 1, 1] AS i RETURN *, count(*) AS c LIMIT 1", 1},
		{"UNWIND [1, 1, 1] AS i RETURN *, count(*) AS c SKIP 1", 0},
		{"UNWIND [1, 2, 3] AS i RETURN *, i + 1 AS x ORDER BY i DESC SKIP 1 LIMIT 1", 1},
		{"UNWIND range(1, 10) AS i WITH i + 1 AS j SKIP 2 LIMIT 4 WHERE j > 4 RETURN j", 3},
		{"UNWIND range(1, 10) AS i WITH DISTINCT i % 3 AS j ORDER BY j SKIP 1 LIMIT 2 WHERE j > 1 RETURN j", 1},
		{"UNWIND range(1, 5) AS i CALL (i) { UNWIND [1, 1, 1] AS j RETURN j, count(*) AS c LIMIT 1 } RETURN i, c", 5},
		{"UNWIND range(1, 2000) AS i CALL { WITH i RETURN i AS j } RETURN *", 2000},
		{"UNWIND range(1, 2000) AS i RETURN i AS a UNION ALL RETURN 42 AS a", 2001},
		{"UNWIND range(1, 2000) AS i RETURN {a: i, b: [i]} AS m", 2000},
		{"UNWIND range(1, 2000) AS i RETURN i % 2 AS a, count(*) AS b", 2},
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
		if run.stream.streamed() {
			require.Equal(t, result.Columns, run.stream.Columns(), tc.query)
		} else {
			require.Equal(t, result.Columns, run.result.Columns, tc.query)
		}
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

// With an aggregate SKIP and LIMIT apply to the groups, wherever the aggregate
// stands: beside a *, in an expression, in a map.
func TestWindowOfAnAggregatingClauseAppliesToItsGroups(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 0)
	const input = "UNWIND [1, 1, 2, 2, 2, 3] AS i "
	for _, tc := range []struct {
		query string
		want  [][]interface{}
	}{
		{"RETURN *, count(*) AS n LIMIT 1", [][]interface{}{{int64(1), int64(2)}}},
		{"RETURN *, count(*) AS n SKIP 1", [][]interface{}{{int64(2), int64(3)}, {int64(3), int64(1)}}},
		{"RETURN *, count(*) AS n SKIP 1 LIMIT 1", [][]interface{}{{int64(2), int64(3)}}},
		{"RETURN *, [count(*)] AS n LIMIT 1", [][]interface{}{{int64(1), []interface{}{int64(2)}}}},
		{"RETURN *, {k: size(collect(i))} AS n SKIP 2", [][]interface{}{{int64(3), map[string]interface{}{"k": int64(1)}}}},
		{"RETURN i, 1 + count(*) AS n LIMIT 1", [][]interface{}{{int64(1), int64(3)}}},
		{"WITH *, count(*) AS n LIMIT 1 RETURN i, n", [][]interface{}{{int64(1), int64(2)}}},
		{"WITH *, count(*) AS n SKIP 1 WHERE n > 1 RETURN i, n", [][]interface{}{{int64(2), int64(3)}}},
		{"RETURN DISTINCT i LIMIT 2", [][]interface{}{{int64(1)}, {int64(2)}}},
		{"RETURN DISTINCT * SKIP 1", [][]interface{}{{int64(2)}, {int64(3)}}},
		{"CALL (i) { UNWIND [i, i, 9] AS j WITH *, count(*) AS n LIMIT 1 RETURN n } RETURN DISTINCT n", [][]interface{}{{int64(2)}}},
	} {
		result, err := exec.Execute(t.Context(), input+tc.query, nil)
		require.NoError(t, err, tc.query)
		require.Equal(t, tc.want, result.Rows, tc.query)
		run := executeStreamed(t.Context(), exec, input+tc.query, 1000)
		<-run.stream.Done()
		require.NoError(t, run.err, tc.query)
		require.Equal(t, tc.want, run.result.Rows, tc.query)
	}
}
