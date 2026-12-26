package cypher

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each form runs a subquery or a clause for 2,000 rows. Its text is read once:
// a value of 8,000 characters in it may cost the statement a little, and a row
// nothing.
func TestSubqueryBodyIsPreparedOncePerStatement(t *testing.T) {
	e := preparationFixture(t, 2000)
	for name, statement := range map[string]string{
		"collect":       preparationRows + "RETURN sum(size(COLLECT { MATCH (f:Stock {id: k}) WHERE f.id <> '§' RETURN f.quality })) AS n",
		"collect limit": preparationRows + "RETURN sum(size(COLLECT { MATCH (f:Stock {id: k}) WHERE f.id <> '§' RETURN f.quality AS v ORDER BY v LIMIT 1 })) AS n",
		"collect order": preparationRows + "RETURN sum(size(COLLECT { MATCH (f:Stock {id: k}) RETURN f.id AS v ORDER BY v <> '§' LIMIT 1 })) AS n",
		"product":       preparationRows + "RETURN sum(COUNT { MATCH (f:Stock {id: k}), (q:Part {code: p}) WHERE f.n = q.n AND q.code <> '§' RETURN f }) AS n",
		"count":         preparationRows + "RETURN sum(COUNT { MATCH (f:Stock) WHERE f.id = k AND f.id <> '§' RETURN f }) AS n",
		"exists":        preparationRows + "RETURN sum(CASE WHEN EXISTS { MATCH (f:Stock) WHERE f.id = k AND f.id <> '§' RETURN f } THEN 1 ELSE 0 END) AS n",
		"union":         preparationRows + "RETURN sum(COUNT { MATCH (f:Stock {id: k}) RETURN f.n AS n UNION ALL MATCH (f:Part {code: p}) WHERE f.code <> '§' RETURN f.n AS n }) AS n",
		"case":          preparationRows + "RETURN sum(CASE i % 2 WHEN 0 THEN COUNT { MATCH (f:Stock) WHERE f.id = k AND f.id <> '§' RETURN f } ELSE 0 END) AS n",
		"comprehension": "WITH range(0, 1999) AS l RETURN size([i IN l WHERE EXISTS { MATCH (f:Stock) WHERE f.id = 'c' + toString(i) AND f.id <> '§' RETURN f } | i]) AS n",
		"reduce":        "WITH range(0, 1999) AS l RETURN reduce(s = 0, i IN l | s + COUNT { MATCH (f:Stock) WHERE f.id = 'c' + toString(i) AND f.id <> '§' RETURN f }) AS n",
		"where":         "MATCH (c:Stock) WHERE EXISTS { MATCH (p:Part) WHERE p.code = 'p' + toString(c.n) AND p.code <> '§' RETURN p } RETURN count(c) AS n",
		"not exists":    "MATCH (c:Stock) WHERE NOT EXISTS { MATCH (p:Part {code: 'p' + toString(c.n)}) MATCH (f:Stock) WHERE f.id = c.id AND f.id <> '§' AND f.n < 0 RETURN f } RETURN count(c) AS n",
		"nested":        preparationRows + "RETURN sum(size(COLLECT { MATCH (f:Stock {id: k}) WHERE EXISTS { MATCH (q:Part) WHERE q.code = p AND q.code <> '§' RETURN q } RETURN f.n })) AS n",
		"quantified":    preparationRows + "WITH i, k LIMIT 300 RETURN sum(COUNT { MATCH (f:Stock {id: k})((a)-[:HAS]->(b)){1,2} WHERE f.id <> '§' RETURN f }) AS n",
		"shortest":      preparationRows + "WITH i, k, p LIMIT 300 RETURN sum(COUNT { MATCH q = shortestPath((f:Stock {id: k})-[:HAS*..2]->(g:Part {code: p})) WHERE f.id <> '§' RETURN q }) AS n",
		"relationship":  preparationRows + "RETURN sum(COUNT { MATCH (f:Stock {id: k})-[h:HAS]->(q:Part) WHERE h.n = i AND q.code <> '§' RETURN q }) AS n",
	} {
		t.Run(name, func(t *testing.T) { requireTextLengthIsPaidOnce(t, e, statement) })
	}
}

// requireEachTextAnalysedOnce runs statement and checks that the plans made no
// analysis of any text twice. It sees no reader that goes past the plans: a long text
// shows those (requireTextLengthIsPaidOnce).
func requireEachTextAnalysedOnce(t *testing.T, e *StorageExecutor, statement string) {
	t.Helper()
	counts := map[string]int{}
	hook := func(kind pipelineClauseAnalysis, text string) { counts[fmt.Sprintf("%d %s", kind, text)]++ }
	old := pipelineClausePlanBuildHook.Swap(&hook)
	_, err := e.Execute(t.Context(), statement, nil)
	pipelineClausePlanBuildHook.Store(old)
	require.NoError(t, err, statement)
	require.NotEmpty(t, counts)
	for reading, times := range counts {
		require.Equal(t, 1, times, reading)
	}
}

// The plans analyse no text twice, whatever the number of rows.
func TestEachTextIsAnalysedOncePerStatement(t *testing.T) {
	e := preparationFixture(t, 50)
	for _, statement := range []string{
		"UNWIND range(0, 49) AS i RETURN sum(size(COLLECT { MATCH (f:Stock) WHERE f.id = 'c' + toString(i) AND f.n >= 0 RETURN f.n AS v ORDER BY v LIMIT 2 })) AS n",
		"UNWIND range(0, 49) AS i RETURN sum(COUNT { MATCH (f:Stock {n: i})-[:HAS]->(q) WHERE q.n = i RETURN count(q) AS c }) AS n",
	} {
		requireEachTextAnalysedOnce(t, e, statement)
	}
}

// What a row brings is bound for that row: its values, its names, and the errors
// of its evaluation, which come at that row and nowhere else.
func TestPreparedBodyBindsEachRow(t *testing.T) {
	e := preparationFixture(t, 10)
	run := func(statement string, params map[string]interface{}) [][]interface{} {
		result, err := e.Execute(t.Context(), statement, params)
		require.NoError(t, err, statement)
		return result.Rows
	}
	list := func(values ...interface{}) []interface{} { return append([]interface{}{}, values...) }
	statement := "UNWIND $keys AS k RETURN COLLECT { MATCH (f:Stock) WHERE f.id = k RETURN f.n LIMIT $limit } AS l"
	require.Equal(t, [][]interface{}{{list(int64(3))}, {list()}, {list()}, {list(int64(1))}}, run(statement, map[string]interface{}{"keys": list("c3", nil, int64(7), "c1"), "limit": int64(1)}))
	require.Equal(t, [][]interface{}{{list()}}, run(statement, map[string]interface{}{"keys": list("c3"), "limit": int64(0)}))
	// One body under two sets of names: Cypher 5 groups by the names each row
	// gives, and a list's own variable is one of them.
	require.Equal(t, [][]interface{}{{list(list(int64(0)), list(int64(1)))}},
		run("RETURN [x IN [0, 1] | COLLECT { MATCH (f:Stock) WHERE f.n < x WITH count(f) AS c RETURN c }] AS l", nil))
	body := "COLLECT { WITH g MATCH (f:Stock) WHERE f.n < 0 WITH count(f) AS c RETURN c }"
	require.Equal(t, [][]interface{}{{list(int64(0))}}, run("UNWIND [1] AS g RETURN "+body+" AS l", nil))
	// A division by zero in the third row is that row's error.
	_, err := e.Execute(t.Context(), "UNWIND [2, 1, 0] AS d RETURN COUNT { MATCH (f:Stock) WHERE f.n = 2 / d RETURN f } AS n", nil)
	require.ErrorContains(t, err, "zero")
	require.Equal(t, [][]interface{}{{int64(1)}, {int64(1)}}, run("UNWIND [2, 1, 0] AS d WITH d WHERE d > 0 RETURN COUNT { MATCH (f:Stock) WHERE f.n = 2 / d RETURN f } AS n", nil))
	// A body no row reaches raises nothing.
	require.Equal(t, [][]interface{}{{nil}}, run("RETURN CASE WHEN false THEN COLLECT { MATCH (f:Stock) WHERE f.n = 1 / 0 RETURN f } END AS l", nil))
}

// Cancelling the statement stops the rows; what was read before stays whole.
func TestPreparedBodyStopsWithItsStatement(t *testing.T) {
	e := preparationFixture(t, 200)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := e.Execute(ctx, "UNWIND range(0, 199) AS i RETURN COLLECT { MATCH (f:Stock) WHERE f.n = i RETURN f.n } AS l", nil)
	require.ErrorIs(t, err, context.Canceled)
	plans := withPipelineClausePlans(context.Background())
	cancelled, stop := context.WithCancel(plans)
	stop()
	query, err := rowSubqueryQueryFor(cancelled, "COUNT", "MATCH (f:Stock) WITH count(f) AS c", map[string]interface{}{"i": 1})
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, query)
	query, err = rowSubqueryQueryFor(plans, "COUNT", "MATCH (f:Stock) WITH count(f) AS c", map[string]interface{}{"i": 1})
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(query, "RETURN 1 AS __count"), query)
}

// Readers of one statement may ask for the same reading at the same time; each
// gets the one that was made.
func TestPreparedReadingsAreSharedByConcurrentReaders(t *testing.T) {
	e := preparationFixture(t, 20)
	ctx := withPipelineClausePlans(t.Context())
	body := "MATCH (f:Stock) WHERE f.id = k AND f.n < 10 WITH f ORDER BY f.n LIMIT 1 RETURN count(f) AS c"
	done := make(chan error, 16)
	for reader := 0; reader < 16; reader++ {
		go func() {
			for i := 0; i < 20; i++ {
				want := int64(0)
				if i < 10 {
					want = 1
				}
				got, _, err := e.rowSubqueryValue(ctx, "COLLECT", body, map[string]interface{}{"k": fmt.Sprintf("c%d", i), "reader": reader})
				if err == nil && !assert.ObjectsAreEqual([]interface{}{want}, got) {
					err = fmt.Errorf("row %d: %v", i, got)
				}
				if err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
	}
	for reader := 0; reader < 16; reader++ {
		require.NoError(t, <-done)
	}
}
