package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A CALL { … } runs its body for each row, and a CALL inside it runs for each of
// the body's rows: the text of either is read once for the statement.
func TestCallBodyIsPreparedOncePerStatement(t *testing.T) {
	e := preparationFixture(t, 2000)
	for name, statement := range map[string]string{
		"call that sets":   preparationRows + "CALL (k) { MATCH (f:Check {id: k}) SET f.t = CASE WHEN f.n < 0 THEN '§' ELSE 'x' END } RETURN count(k) AS n",
		"call that merges": preparationRows + "CALL (k) { MERGE (m:Mark {id: k}) ON CREATE SET m.n = 1 ON MATCH SET m.t = CASE WHEN m.n < 0 THEN '§' ELSE 'x' END } RETURN count(k) AS n",
		"foreach":          "MATCH (f:Check {id: 'c1'}) FOREACH (i IN range(0, 1999) | SET f.t = CASE WHEN f.n < 0 THEN '§' ELSE i END) RETURN count(f) AS n",
		"optional match":   preparationRows + "OPTIONAL MATCH (f:Check {id: k}) WHERE i >= 0 AND f.id <> '§' RETURN count(f.verdict) AS n",
		"call":             preparationRows + "CALL (k) { MATCH (f:Check {id: k}) WHERE f.id <> '§' RETURN f.n AS v } RETURN count(v) AS n",
		"call optional":    preparationRows + "CALL (k) { OPTIONAL MATCH (f:Check {id: k}) WHERE f.id <> '§' RETURN f.n AS v } RETURN count(v) AS n",
		"call union":       preparationRows + "CALL (k, p) { MATCH (f:Check {id: k}) RETURN f.n AS v UNION ALL MATCH (f:Part {code: p}) WHERE f.code <> '§' RETURN f.n AS v } RETURN count(v) AS n",
		"call with":        preparationRows + "CALL (k) { MATCH (f:Check {id: k}) WITH f, f.id AS id WHERE id <> '§' RETURN f.n AS v } RETURN count(v) AS n",
		"call aggregate":   preparationRows + "CALL (k) { MATCH (f:Check {id: k}) WITH f.id AS id, count(f) AS c ORDER BY c WHERE id <> '§' RETURN c AS v } RETURN count(v) AS n",
		"call in a call":   preparationRows + "CALL (k, p) { MATCH (f:Check {id: k}) CALL (p) { MATCH (q:Part {code: p}) WHERE q.code <> '§' RETURN q.n AS v } RETURN v } RETURN count(v) AS n",
	} {
		t.Run(name, func(t *testing.T) { requireTextLengthIsPaidOnce(t, e, statement) })
	}
	small := preparationFixture(t, 50)
	for _, statement := range []string{
		"MATCH (c:Check) CALL (c) { OPTIONAL MATCH (c)-[:HAS]->(q:Part) WHERE q.n >= 0 WITH c, collect(q.n) AS l CALL (c) { MATCH (d:Check) WHERE d.id = c.id RETURN d.n AS v } RETURN v + size(l) AS s } RETURN sum(s) AS n",
		"MATCH (c:Check) CALL (c) { MATCH (d:Check {id: c.id}) RETURN d.n AS v UNION ALL OPTIONAL MATCH (c)-[:HAS]->(q) WHERE q.n < 9 RETURN q.n AS v } RETURN sum(v) AS n",
		"MATCH (c:Check) CALL (c) { MERGE (m:Mark {id: c.id}) ON CREATE SET m.n = c.n ON MATCH SET m.n = 1 SET m.a = 1, m:Seen REMOVE m.a WITH m DETACH DELETE m } RETURN count(c) AS n",
	} {
		requireEachTextAnalysedOnce(t, small, statement)
	}
}

// Each row's body sees the values of its row and what the rows before it wrote.
func TestPreparedCallBindsEachRow(t *testing.T) {
	e := preparationFixture(t, 10)
	run := func(statement string, params map[string]interface{}) [][]interface{} {
		result, err := e.Execute(t.Context(), statement, params)
		require.NoError(t, err, statement)
		return result.Rows
	}
	// The rows of a transaction's own writes are read by the next row's body.
	require.Equal(t, [][]interface{}{{int64(0), int64(1)}, {int64(1), int64(2)}, {int64(2), int64(3)}},
		run("UNWIND range(0, 2) AS i CALL (i) { MATCH (x:New) WITH count(x) AS before CREATE (:New {i: i}) RETURN before } RETURN i, before + 1 AS n", nil))
	require.Equal(t, [][]interface{}{{int64(1), nil}, {int64(2), int64(2)}, {int64(3), nil}},
		run("UNWIND [1, 2, 3] AS i CALL (i) { OPTIONAL MATCH (f:Check) WHERE f.n = i AND f.n = $n RETURN f.n AS v } RETURN i, v", map[string]interface{}{"n": int64(2)}))
	// A write clause that runs for each row writes the values of its row, and
	// what it counts is counted for each.
	require.Equal(t, [][]interface{}{{int64(1), int64(10), "m1"}, {int64(2), int64(20), "m2"}, {int64(1), int64(11), "again"}},
		run("UNWIND [[1, 10], [2, 20], [1, 11]] AS p CALL (p) { MERGE (m:Mark {id: 'm' + toString(p[0])}) ON CREATE SET m.t = m.id ON MATCH SET m.t = 'again' SET m.n = p[1] RETURN m.n AS n, m.t AS t } RETURN p[0] AS i, n, t", nil))
	result, err := e.Execute(t.Context(), "MATCH (m:Mark) CALL (m) { SET m.u = 1, m.v = null REMOVE m.t WITH m WHERE m.n > 15 DELETE m } RETURN count(*) AS n", nil)
	require.NoError(t, err)
	require.Equal(t, 1, result.Stats.NodesDeleted)
	require.Equal(t, [][]interface{}{{int64(11), int64(1), nil}}, run("MATCH (m:Mark) RETURN m.n, m.u, m.t", nil))
	// OPTIONAL CALL keeps the row whose body has none.
	require.Equal(t, [][]interface{}{{int64(3), int64(3)}, {int64(30), nil}},
		run("UNWIND [3, 30] AS i OPTIONAL CALL (i) { MATCH (f:Check {id: 'c' + toString(i)}) RETURN f.n AS v } RETURN i, v", nil))
	_, err = e.Execute(t.Context(), "UNWIND [1, 0] AS d CALL (d) { MATCH (f:Check) WHERE f.n = 1 / d RETURN f.n AS v } RETURN v", nil)
	require.ErrorContains(t, err, "zero")
}
