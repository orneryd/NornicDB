package cypher

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// cancellationFixture has six checks c0 to c5, each with a part, behind the cache of
// results that a server has.
func cancellationFixture(t *testing.T) *StorageExecutor {
	t.Helper()
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "cancellation"))
	for _, statement := range []string{
		"CREATE CONSTRAINT stock_id FOR (n:Stock) REQUIRE n.id IS UNIQUE",
		"CREATE INDEX part_code FOR (n:Part) ON (n.code)",
		"UNWIND range(0, 5) AS i CREATE (:Stock {id: 'c' + toString(i), n: i})-[:HAS {n: i}]->(:Part {code: 'p' + toString(i), n: i})",
	} {
		_, err := e.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return e
}

// stoppingContext cancels its statement when it is asked for the left-th time whether
// the statement goes on.
type stoppingContext struct {
	context.Context
	cancel      context.CancelFunc
	left, asked atomic.Int64
}

func (c *stoppingContext) Err() error {
	c.asked.Add(1)
	if c.left.Add(-1) == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

// Wherever a cancellation stops a statement, in each of its readings too, the statement
// says that it was cancelled, or it has its whole answer, and so has the next statement
// with this text. v1.5.6 called the text invalid at some of these places, and at others
// it kept an empty answer for everyone who asked again.
func TestCancelledStatementAnswersWithItsCancellation(t *testing.T) {
	for name, statement := range map[string]string{
		"collect union":   "UNWIND [1, 2] AS i RETURN COLLECT { MATCH (c:Stock {n: i}) RETURN c.n AS n UNION ALL MATCH (d:Part {n: i}) RETURN d.n AS n } AS r",
		"call union":      "UNWIND [1, 2] AS i CALL (i) { MATCH (c:Stock {n: i}) RETURN c.n AS n UNION MATCH (d:Part {n: i}) RETURN d.n AS n } RETURN n ORDER BY n",
		"union":           "MATCH (c:Stock) WHERE c.n < 2 RETURN c.n AS n UNION MATCH (d:Part) WHERE d.n < 3 RETURN d.n AS n",
		"collect ordered": "UNWIND [1, 2] AS i RETURN COLLECT { MATCH (c:Stock) WHERE c.n = i AND c.id <> 'x' WITH c ORDER BY c.n DESC LIMIT 1 RETURN c.n } AS r",
		"call optional":   "UNWIND [1, 2] AS i CALL (i) { OPTIONAL MATCH (c:Stock {n: i}) WHERE c.n > 0 CALL (c) { OPTIONAL MATCH (c)-[:HAS]->(d) RETURN d.n AS v } RETURN v } RETURN v",
		"operands":        "UNWIND [1, 2] AS i RETURN EXISTS { MATCH (c:Stock {n: i}) WHERE c.n > 1 } OR i = 1 AS a, COUNT { MATCH (c:Stock), (p:Part) WHERE c.n = p.n AND c.n = i } AS b",
		"shortest":        "UNWIND [1, 2] AS i RETURN COUNT { MATCH p = shortestPath((f:Stock {n: i})-[:HAS*..2]->(g:Part {n: i})) RETURN p } AS r",
		"quantified":      "UNWIND [1, 2] AS i RETURN COUNT { MATCH (f:Stock {n: i})((a)-[:HAS]->(b)){1,2} WHERE f.n = i RETURN f } AS r",
		"aggregate":       "UNWIND [1, 2] AS i RETURN COLLECT { MATCH (c:Stock {n: i}) WITH count(c) AS n RETURN n } AS r",
		"comprehension":   "UNWIND [1, 2] AS i MATCH (c:Stock) WHERE c.id IN ['c1', 'c2'] AND c.n = i RETURN [(c)-[h:HAS]->(p) WHERE p.n = i | p.code] AS l, size([(c)--() | 1]) > 0 AS b",
		"call merge":      "UNWIND [1, 2] AS i CALL (i) { MERGE (m:Mark {id: i}) ON CREATE SET m.n = 1 ON MATCH SET m.n = 1 WITH m REMOVE m.x SET m.y = i RETURN m.y AS y } RETURN y",
		"foreach":         "MATCH (c:Stock {id: 'c1'}) FOREACH (i IN [1, 2] | MERGE (m:Mark {id: 'f' + toString(i)}) ON MATCH SET m.t = i) RETURN c.n AS n",
		"traversal":       "MATCH (c:Stock)-[h:HAS]->(p:Part) WHERE p.n > 2 AND c.n < 6 AND h.n <> 4 RETURN c.n AS n, p.code AS p ORDER BY n",
		"exists":          "MATCH (c:Stock) WHERE EXISTS { MATCH (c)-[:HAS]->(p:Part) WHERE p.n > 3 } RETURN c.n AS n ORDER BY n",
		"count label":     "MATCH (c:Stock) RETURN count(c) AS n",
		"count nodes":     "MATCH (n) RETURN count(*) AS n",
		"count links":     "MATCH ()-[h:HAS]->() RETURN count(h) AS n",
		"count pattern":   "MATCH (c:Stock)-[:HAS]->(p:Part) RETURN count(p) AS n",
		"count paths":     "MATCH (c:Stock)-[:HAS*1..2]->(p) RETURN count(p) AS n",
		"groups":          "MATCH (c:Stock)-[:HAS]->(p:Part) RETURN c.id AS id, count(p) AS k ORDER BY id",
		"lookup":          "MATCH (c:Stock {id: 'c1'}) RETURN c.n AS n",
		"scan":            "MATCH (c:Stock) WHERE c.n <> 7 RETURN sum(c.n) AS n",
		"first rows":      "MATCH (c:Stock) RETURN c LIMIT 100",
		"last rows":       "MATCH (c:Stock) RETURN c.n AS n ORDER BY n DESC LIMIT 2",
		"optional":        "MATCH (c:Stock) OPTIONAL MATCH (c)-[:HAS]->(p:Part) WHERE p.n > 2 RETURN c.n AS n, p.n AS p ORDER BY n",
		"range":           "UNWIND range(1, 5) AS i RETURN i",
		"value":           "RETURN 1 + 1 AS n",
		"procedure":       "CALL db.labels() YIELD label RETURN label ORDER BY label",
		"bare procedure":  "CALL db.relationshipTypes()",
		"set and return":  "MATCH (c:Stock {id: 'c1'}) SET c.w = 1 RETURN c.w AS w",
		"create, return":  "CREATE (x:New {n: 1}) RETURN x.n AS n",
		"merge, return":   "MERGE (x:Mark {id: 1}) RETURN x.id AS n",
		"write and count": "MATCH (c:Stock) SET c.w = 1 RETURN count(c) AS n",
		"call set":        "UNWIND [1, 2] AS i CALL (i) { MATCH (c:Stock {n: i}) SET c.v = i RETURN c.v AS v ORDER BY v LIMIT 1 } RETURN v",
	} {
		t.Run(name, func(t *testing.T) {
			e := cancellationFixture(t)
			control, err := e.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			stopAt := func(check int64) (asked int64) {
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				ctx := &stoppingContext{Context: parent, cancel: cancel}
				ctx.left.Store(check)
				e.cache.Invalidate()
				result, err := e.Execute(ctx, statement, nil)
				if err == nil {
					require.Equal(t, control.Rows, result.Rows, "check %d", check)
				} else {
					require.True(t, errors.Is(err, context.Canceled), "check %d: %v", check, err)
				}
				if parent.Err() != nil {
					result, err = e.Execute(t.Context(), statement, nil)
					require.NoError(t, err)
					require.Equal(t, control.Rows, result.Rows, "the next caller, after check %d", check)
				}
				return ctx.asked.Load()
			}
			for check, checks := int64(1), stopAt(0); check <= checks; check++ {
				stopAt(check)
			}
		})
	}
}

// An error with a cause is no finding of a reader that was stopped, whatever its
// status: here a procedure fails, and the statement is cancelled at the same time.
func TestErrorWithACauseStaysWhenTheStatementIsCancelled(t *testing.T) {
	e := cancellationFixture(t)
	t.Cleanup(ClearUserProcedures)
	cause := errors.New("the disk is full")
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "cancellation.fails", Signature: "cancellation.fails() :: (c :: INTEGER)", Mode: ProcedureModeRead,
		Returns: []ProcedureColumn{{Name: "c", Type: "INTEGER"}}}, func(context.Context, *StorageExecutor, string, []interface{}) (*ExecuteResult, error) {
		cancel()
		return nil, &classifiedCypherError{cause: cause, code: "Neo.ClientError.Statement.SyntaxError"}
	}))
	_, err := e.Execute(parent, "UNWIND [1] AS i CALL cancellation.fails() YIELD c RETURN i, c", nil)
	require.ErrorIs(t, err, cause)
}

// A reading that was stopped is not kept for the other statements of the process.
func TestStoppedReadingIsNotKeptForTheProcess(t *testing.T) {
	const body = "(n:Stock WHERE n.n IN (list))-[h:HAS]->(m:Part)"
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	rows := []pipelineRow{{"n": nil}}
	require.NoError(t, validateBoundPatternNodes(stopped, rows, body))
	require.NoError(t, validateBoundPatternNodes(t.Context(), rows, body))
	variables, kept := patternNodeVariables.get(body)
	require.True(t, kept)
	require.Equal(t, []string{"n", "m"}, variables, "of the whole pattern")
}
