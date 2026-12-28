package cypher

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func newLinkedExecutor(t *testing.T, nodes int) *StorageExecutor {
	t.Helper()
	resetTransactionMemory(t)
	e := newTransactionMemoryExecutor(t)
	_, err := e.Execute(t.Context(), fmt.Sprintf("UNWIND range(1, %d) AS i CREATE (:L {q: i, g: 1})-[:R]->(:M {q: i})", nodes), nil)
	require.NoError(t, err)
	return e
}

// A subquery inside a map literal gives the lists of its condition back once. It gave them
// back twice, and an account below zero refuses every request, however high the limit is.
func TestSubqueryInsideAMapGivesItsListsBackOnce(t *testing.T) {
	const nodes = "MATCH (n:L {g: 1}) WHERE size([y IN range(1, 100) | y]) > 0"
	const paths = "MATCH (n:L {g: 1})-[:R]->(:M) WHERE size([y IN range(1, 100) | y]) > 0"
	hundred := map[string]interface{}{"c": int64(100)}
	list := make([]interface{}, 100)
	for i := range list {
		list[i] = int64(i + 1)
	}
	for query, want := range map[string][][]interface{}{
		"UNWIND range(1, 3) AS i RETURN i, {c: COUNT { " + nodes + " }} AS m":      {{int64(1), hundred}, {int64(2), hundred}, {int64(3), hundred}},
		"UNWIND range(1, 3) AS i RETURN i, {c: COUNT { " + paths + " }} AS m":      {{int64(1), hundred}, {int64(2), hundred}, {int64(3), hundred}},
		"RETURN {c: COUNT { " + nodes + " }} AS m, [x IN range(1, 100) | x] AS l":  {{hundred, list}},
		"RETURN {c: EXISTS { " + nodes + " }} AS m, [x IN range(1, 100) | x] AS l": {{map[string]interface{}{"c": true}, list}},
		"RETURN COUNT { " + nodes + " } AS c, [x IN range(1, 100) | x] AS l":       {{int64(100), list}}, // no map around it
	} {
		for _, limit := range []int64{0, 16 << 20, 1 << 30} {
			t.Run(fmt.Sprintf("%s/limit %d", query, limit), func(t *testing.T) {
				e := newLinkedExecutor(t, 100)
				ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: limit})
				result, err := e.Execute(t.Context(), query, nil)
				require.NoError(t, err)
				require.Equal(t, want, result.Rows)
			})
		}
	}
}

// The other side of the same fault: what was given back twice hid what the statement holds,
// so a limit of 4 MiB let 12 MiB of text through.
func TestSubqueryInsideAMapDoesNotRaiseTheLimit(t *testing.T) {
	const query = "UNWIND range(1, $rows) AS i RETURN size(collect({c: COUNT { MATCH (n:L {g: 1}) WHERE size([y IN range(1, 100) | y]) > 0 }, t: $s + toString(i)})) AS l"
	text := strings.Repeat("x", 64<<10)
	for rows, answered := range map[int64]bool{32: true, 192: false} {
		t.Run(fmt.Sprint(rows, " rows"), func(t *testing.T) {
			e := newLinkedExecutor(t, 15)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 4 << 20})
			result, err := e.Execute(t.Context(), query, map[string]interface{}{"rows": rows, "s": text})
			if !answered {
				require.ErrorContains(t, err, "db.memory.transaction.max")
				return
			}
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{rows}}, result.Rows)
		})
	}
}
