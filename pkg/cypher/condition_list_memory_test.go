package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

const listOf500 = "size(reverse(range(1, 500))) = 500" // about 12 KB while it is evaluated

func newStockExecutor(t *testing.T) *StorageExecutor {
	t.Helper()
	resetTransactionMemory(t)
	e := newTransactionMemoryExecutor(t)
	for _, statement := range []string{"UNWIND range(0, 9) AS i CREATE (:Stock {n: i})", "UNWIND range(1, 60) AS i CREATE (:Row {i: i})"} {
		_, err := e.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	return e
}

// Within 1 MiB a statement gets through its rows when the condition of each needs one list
// at a time.
func TestRowsDoNotAddUpTheListsOfACondition(t *testing.T) {
	for query, want := range map[string]int64{
		"UNWIND range(1, 5000) AS i WITH i WHERE " + listOf500 + " RETURN count(i) AS n":                                                 5000,
		"UNWIND range(1, 1000) AS i MATCH (f:Stock {n: i % 10}) WHERE " + listOf500 + " RETURN count(f) AS n":                            1000, // the MATCH keeps its rows
		"MATCH (r:Row) UNWIND range(1, 20) AS i WITH r, i WHERE size([x IN range(1, 500) | x + i]) > 0 AND r.i > 0 RETURN count(*) AS n": 1200,
		"UNWIND range(1, 5000) AS i WITH i WHERE reduce(s = 0, x IN range(1, 500) | s + x) > i - 5000 RETURN count(i) AS n":              5000,
	} {
		t.Run(query, func(t *testing.T) {
			e := newStockExecutor(t)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
			result, err := e.Execute(t.Context(), query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{want}}, result.Rows)
		})
	}
}

// The name discount is no COUNT subquery, and an expression around the condition does not
// keep its lists: a map with a COUNT over 60 nodes needs one list at a time.
func TestAConditionGivesItsListsBackWhateverIsAroundIt(t *testing.T) {
	const counted = "MATCH (r:Row) WHERE " + listOf500
	sixty := map[string]interface{}{"c": int64(60)}
	for query, want := range map[string][][]interface{}{
		"UNWIND range(1, 5000) AS i WITH i WHERE size(reverse(range(1, 500))) = {discount: 500}.discount RETURN count(i) AS n": {{int64(5000)}},
		"RETURN {c: COUNT { " + counted + " }} AS m":                                        {{sixty}},
		"RETURN {c: COUNT { MATCH (r:Row) WHERE size([y IN range(1, 500) | y]) > 0 }} AS m": {{sixty}},
		"RETURN COUNT { " + counted + " } AS c":                                             {{int64(60)}},
	} {
		t.Run(query, func(t *testing.T) {
			e := newStockExecutor(t)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 256 << 10})
			result, err := e.Execute(t.Context(), query, nil)
			require.NoError(t, err)
			require.Equal(t, want, result.Rows)
		})
	}
}
