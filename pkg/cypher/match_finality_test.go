package cypher

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// finalReadStore holds :F with Q = 11 to 22, the first eight of them also with q = 1 to 8
// and a relationship to an :E with the negative q, and :V with q = 1 to 400 and g = h = q % 2.
func finalReadStore(t *testing.T) *StorageExecutor {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, statement := range []string{
		"UNWIND range(1, 8) AS i CREATE (:F {q: i, Q: i + 10, k: i % 2})-[:R]->(:E {q: 0 - i})", "UNWIND range(9, 12) AS i CREATE (:F {Q: i + 10, k: i % 2})",
		"UNWIND range(1, 400) AS i CREATE (:V {q: i, g: i % 2, h: i % 2})-[:S {g: i % 2}]->(:Z {v: i})",
		"CREATE INDEX FOR (n:F) ON (n.q)", "CREATE INDEX FOR (n:F) ON (n.Q)", "CREATE INDEX FOR (n:V) ON (n.q)", "CREATE INDEX FOR (n:V) ON (n.g)", "CREATE INDEX FOR (n:Z) ON (n.v)", "CREATE INDEX FOR ()-[r:S]-() ON (r.g)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return exec
}

// Every function of the catalog that a result cache must not keep is either drawn anew at
// each call or the same all through a statement. A new one has to be put in one of the two.
func TestVolatileFunctionsAreDrawnOrStatementConstant(t *testing.T) {
	drawn := map[string]bool{"rand": true, "randomUUID": true, "uuid": true, "apoc.create.uuid": true,
		"date.realtime": true, "datetime.realtime": true, "localdatetime.realtime": true, "localtime.realtime": true, "time.realtime": true, "gds.graph.exists": true, "gds.util.nodeProperty": true, "policy": true}
	constant := map[string]bool{"timestamp": true, "decay": true, "decayScore": true, "graph.byName": true, "graph.byElementId": true,
		"date": true, "datetime": true, "localdatetime": true, "localtime": true, "time": true, "local_datetime": true, "local_time": true, "zoned_datetime": true, "zoned_time": true,
		"date.statement": true, "datetime.statement": true, "localdatetime.statement": true, "localtime.statement": true, "time.statement": true,
		"date.transaction": true, "datetime.transaction": true, "localdatetime.transaction": true, "localtime.transaction": true, "time.transaction": true,
		"date.truncate": true, "datetime.truncate": true, "localdatetime.truncate": true, "localtime.truncate": true, "time.truncate": true,
		"gds.alpha.linkprediction.adamicAdar": true, "gds.alpha.linkprediction.commonNeighbors": true, "gds.alpha.linkprediction.preferentialAttachment": true, "gds.alpha.linkprediction.resourceAllocation": true, "gds.alpha.linkprediction.sameCommunity": true, "gds.alpha.linkprediction.totalNeighbors": true,
		"gds.graph.project": true, "gds.util.NaN": true, "gds.util.asNode": true, "gds.util.asNodes": true, "gds.util.infinity": true, "gds.util.isFinite": true, "gds.util.isInfinite": true, "gds.version": true}
	for _, function := range cypherFunctionCatalog {
		require.Equal(t, drawn[function.name], function.drawnPerCall, function.name)
		if function.cacheVolatility == functionStable {
			require.False(t, function.drawnPerCall, "%s gives another value at each call and a result cache keeps it", function.name)
		} else {
			require.True(t, drawn[function.name] || constant[function.name], "%s is volatile: does its value change within a statement?", function.name)
		}
	}
	for expression, want := range map[string]bool{"rand()": true, "toInteger(RAND ( ) * 2)": true, "randomUUID()": true, "uuid()": true, "uuid('0-0')": false, "datetime.realtime()": true, "apoc.create.uuid()": true, "gds.graph.exists(n.s)": true, "policy(n).accessCount > 1": true,
		"timestamp()": false, "datetime()": false, "$rand": false, "'rand()'": false, "`rand` + 1": false, "[1, rand()]": true} {
		got, unknown := callsInStatement(t.Context(), expression)
		require.Equal(t, want, got, expression)
		require.False(t, unknown, expression)
	}
	_, unknown := callsInStatement(t.Context(), "my.own.function(1)")
	require.True(t, unknown)
}

// policyReadObserver writes another access record of the entity right before each read of it,
// as the access of another client would: the first read finds the count 1, the next one 2.
type policyReadObserver struct {
	fixtureowner.QueryReadObserver
	write func(count int64)
	reads int64
}

func (o *policyReadObserver) Access(ctx context.Context, kind, detail string) *queryprofile.ReadCounter {
	if kind == profileKindKnowledgePolicyAccessMetaPoint {
		o.reads++
		o.write(o.reads)
	}
	return o.QueryReadObserver.Access(ctx, kind, detail)
}

func (o *policyReadObserver) WithLifetime(lifetime, _ context.Context) context.Context {
	return queryprofile.WithObserver(lifetime, o)
}

// policy() reads the access record of its entity, which others write while the statement runs:
// a condition with it is asked for every row, not once for the node.
func TestConditionWithPolicyIsAskedForEachRow(t *testing.T) {
	exec := finalReadStore(t)
	_, err := exec.storage.CreateNode(t.Context(), &storage.Node{ID: "read", Labels: []string{"P"}, Properties: map[string]any{"q": int64(1)}})
	require.NoError(t, err)
	_, err = exec.Execute(t.Context(), "CREATE INDEX FOR (n:P) ON (n.q)", nil)
	require.NoError(t, err)
	target, engine := storage.QualifiedEntityID(exec.storage, "read"), unwrapBadgerEngine(exec.storage)
	for _, statement := range []string{
		// the scan of the label tests the whole WHERE, so its nodes are the answer for a row
		"UNWIND range(1, 400) AS i MATCH (n:P) WHERE policy(n).accessCount % 2 = 0 RETURN i LIMIT 400",
		"UNWIND range(1, 400) AS i MATCH (n:P) WHERE policy(n).accessCount % 2 = 0 WITH i LIMIT 400 RETURN i",
		// the index finds the node, and the WHERE is tested on the row
		"UNWIND range(1, 400) AS i MATCH (n:P {q: 1}) WHERE policy(n).accessCount % 2 = 0 RETURN i LIMIT 400",
		"UNWIND range(1, 400) AS i MATCH (n:P {q: 1}) WHERE policy(n).accessCount % 2 = 0 WITH i LIMIT 400 RETURN i",
		"UNWIND range(1, 400) AS i MATCH (n:P) WHERE n.q = 1 AND policy(n).accessCount % 2 = 0 RETURN i LIMIT 400",
	} {
		t.Run(statement, func(t *testing.T) {
			observer := &policyReadObserver{write: func(count int64) {
				_, err := engine.WriteAccessMeta(context.Background(), knowledgepolicy.AccessMetaWriteRequest{Mode: knowledgepolicy.RecordState, EntityID: target,
					Entry: &knowledgepolicy.AccessMetaEntry{TargetID: target, TargetScope: knowledgepolicy.ScopeNode, Fixed: knowledgepolicy.AccessMetaFixedFields{AccessCount: count}}})
				require.NoError(t, err)
			}}
			result, err := exec.Execute(queryprofile.WithObserver(t.Context(), observer), statement, nil)
			require.NoError(t, err, statement)
			require.Equal(t, int64(400), observer.reads, "reads of %s", statement)
			require.Len(t, result.Rows, 200, statement)
		})
	}
}

// A condition that chance decides is asked once for every row and node: the candidates of an
// earlier row do not answer it for the next. A value for an index is another matter, that
// one is drawn before the read.
func TestDrawnConditionIsAskedForEachRow(t *testing.T) {
	exec := finalReadStore(t)
	params := map[string]interface{}{"p": 0.5}
	for _, statement := range []string{
		"MATCH (n:V) WHERE n.h = toInteger(rand()*2) RETURN n.h LIMIT 400", "MATCH (n:V) WHERE rand() < $p RETURN n.g LIMIT 400",
		"MATCH (n:V) WHERE n.q > 0 AND rand() < $p RETURN n.g ORDER BY n.q LIMIT 400",
		"UNWIND range(1, 400) AS i MATCH (n:V {q: 1}) WHERE rand() < $p RETURN i % 2 LIMIT 400", "UNWIND range(1, 400) AS i MATCH (n:V {q: 1}) WHERE rand() < 0.5 RETURN i % 2 LIMIT 400",
		"UNWIND range(1, 400) AS i MATCH (n:V {q: 1}) WHERE rand() < $p WITH i LIMIT 400 RETURN i % 2", "UNWIND range(1, 400) AS i MATCH (n:V) WHERE n.q = 1 AND rand() < $p RETURN i % 2 LIMIT 400",
		"UNWIND range(1, 400) AS i OPTIONAL MATCH (n:V {q: 1}) WHERE rand() < $p WITH i, n WHERE n IS NOT NULL RETURN i % 2 LIMIT 400",
		"UNWIND range(1, 400) AS i MATCH (n:V) WHERE n.q > 399 AND rand() < $p RETURN i % 2 ORDER BY n.q LIMIT 400",
	} {
		for range 3 {
			result, err := exec.Execute(t.Context(), statement, params)
			require.NoError(t, err, statement)
			require.Greater(t, len(result.Rows), 130, statement)
			require.Less(t, len(result.Rows), 270, statement)
			seen := map[interface{}]bool{}
			for _, row := range result.Rows {
				seen[row[0]] = true
			}
			require.Len(t, seen, 2, statement)
		}
	}
}

// An index orders and bounds the rows only for the very node and property the statement names.
func TestOrderedReadNamesTheMatchedNode(t *testing.T) {
	exec := finalReadStore(t)
	one := func(values ...interface{}) (rows [][]interface{}) {
		for _, value := range values {
			if number, ok := value.(int); ok {
				value = int64(number)
			}
			rows = append(rows, []interface{}{value})
		}
		return rows
	}
	for _, test := range []struct {
		statement string
		rows      [][]interface{}
	}{
		// RETURN and WITH give the name n to a map
		{"MATCH (n:F) WHERE n.q IS NOT NULL RETURN {q: 0 - n.q} AS n ORDER BY n.q LIMIT 2", one(map[string]interface{}{"q": int64(-8)}, map[string]interface{}{"q": int64(-7)})},
		{"MATCH (n:F) WHERE n.q IS NOT NULL RETURN {q: 0 - n.q} AS n ORDER BY n.q SKIP 1 LIMIT 2", one(map[string]interface{}{"q": int64(-7)}, map[string]interface{}{"q": int64(-6)})},
		{"MATCH (n:F) WHERE n.q > 0 WITH {q: 0 - n.q} AS n ORDER BY n.q SKIP 1 LIMIT 2 RETURN n.q", one(-7, -6)},
		{"MATCH (n:F)-[:R]->(m:E) WHERE n.q > 0 WITH m AS n ORDER BY n.q LIMIT 2 RETURN n.q", one(-8, -7)},
		{"MATCH (n:F)-[:R]->(m:E) WHERE n.q > 0 RETURN m AS n, m.q AS q ORDER BY n.q LIMIT 1", nil},
		// q and Q are two properties
		{"MATCH (n:F) WHERE n.Q IS NOT NULL RETURN n.q ORDER BY n.q SKIP 7 LIMIT 3", one(8, nil, nil)},
		{"MATCH (n:F) WHERE n.Q IS NOT NULL RETURN n.q ORDER BY n.q LIMIT 10", one(1, 2, 3, 4, 5, 6, 7, 8, nil, nil)},
		{"MATCH (n:F) WHERE n.Q IS NOT NULL RETURN n.q ORDER BY n.q DESC LIMIT 5", one(nil, nil, nil, nil, 8)},
		{"MATCH (n:F) WHERE n.Q IS NOT NULL WITH n ORDER BY n.q DESC SKIP 1 LIMIT 4 WHERE n.k >= 0 RETURN n.q", one(nil, nil, nil, 8)},
		// n and N are two variables
		{"WITH {q: 3} AS N MATCH (n:F) WHERE N.q = 3 RETURN count(n)", one(12)}, {"WITH {q: 3} AS N MATCH (n:F) WHERE N.q IN [3] RETURN count(n)", one(12)}, {"WITH {q: 3} AS N MATCH (n:F) WHERE N.q > 2 RETURN count(n)", one(12)},
		{"WITH {q: 3} AS N MATCH (n:F) WHERE N.q IS NOT NULL RETURN n.q ORDER BY n.q DESC LIMIT 5", one(nil, nil, nil, nil, 8)},
	} {
		result, err := exec.Execute(t.Context(), test.statement, nil)
		require.NoError(t, err, test.statement)
		if test.rows == nil {
			require.Equal(t, int64(-8), result.Rows[0][1], test.statement)
			continue
		}
		require.Equal(t, test.rows, result.Rows, test.statement)
	}
}

// Of an index in the wanted order and one that lists the few nodes that can pass, the one
// that reads less is read, with and without SKIP, on a node and on either end of a relationship.
func TestOrderedReadGivesWayToASelectiveSeek(t *testing.T) {
	exec := finalReadStore(t)
	for _, statement := range []string{
		"MATCH (n:V)-[:S]->(m:Z) SET n.few = toInteger((400 - n.q) / 10), m.few = toInteger((400 - n.q) / 10), m.half = n.q % 2", "CREATE INDEX FOR (n:Z) ON (n.half)", "MATCH (n:V) WHERE n.q > 390 SET n.rare = 1", "CREATE INDEX FOR (n:V) ON (n.rare)", "CREATE INDEX FOR (n:V) ON (n.few)", "CREATE INDEX FOR (n:Z) ON (n.few)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	for _, test := range []struct {
		statement string
		first     int64
		read      int64 // at most, nodes sought
	}{
		{"MATCH (n:V) WHERE n.q > 0 AND n.few = 1 RETURN n.q ORDER BY n.q LIMIT 5", 381, 60},
		{"MATCH (n:V) WHERE n.q > 0 AND n.few = 1 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 383, 10},
		{"MATCH (n:V)-[:S]->(m:Z) WHERE n.q > 0 AND n.few = 1 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 383, 30},
		{"MATCH (n:V)-[:S]->(m:Z) WHERE m.v > 0 AND n.few = 1 RETURN m.v ORDER BY m.v LIMIT 5", 381, 320}, // compared after 32 of the 200 start nodes read
		{"MATCH (n:V)-[:S]->(m:Z) WHERE m.v > 0 AND n.few = 1 RETURN m.v ORDER BY m.v SKIP 2 LIMIT 5", 383, 60},
		{"MATCH (n:V)-[:S]->(m:Z) WHERE n.q > 0 AND m.few = 1 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 383, 420}, // the range on n.q is read first
		{"MATCH (n:V)-[:S]->(m:Z) WHERE m.v > 0 AND n.q > 390 RETURN m.v ORDER BY m.v SKIP 2 LIMIT 3", 393, 60},
		{"MATCH (n:V) WHERE n.few < 2 AND n.q > 0 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 383, 40},
		{"MATCH (n:V) WHERE n.rare IS NOT NULL RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 393, 20},
		// the order is the cheaper one
		{"MATCH (n:V)-[:S]->(m:Z) WHERE n.q > 0 AND m.half = 1 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 5, 240},
		{"MATCH (n:V)-[:S]->(m:Z) WHERE m.v > 0 AND n.g = 1 RETURN m.v ORDER BY m.v SKIP 2 LIMIT 5", 5, 240},
		{"MATCH (n:V) WHERE n.q > 0 RETURN n.q ORDER BY n.q LIMIT 5", 1, 5}, {"MATCH (n:V) WHERE n.q > 0 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 3, 7},
		{"MATCH (n:V) WHERE n.q > 0 AND n.g = 1 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 5, 14},
		{"MATCH (n:V)-[:S]->(m:Z) WHERE n.q > 0 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 5", 3, 220},
	} {
		reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), test.statement, nil)
		require.NoError(t, err, test.statement)
		require.Equal(t, test.first, result.Rows[0][0], test.statement)
		require.Zero(t, reads.scanned(), test.statement)
		require.LessOrEqual(t, reads.sought(), test.read, test.statement)
	}
}

// An OR over an index and an EXISTS that one node answers read no more nodes than they need.
func TestLimitReachesEveryIndexRead(t *testing.T) {
	exec := finalReadStore(t)
	for statement, read := range map[string]int64{
		"MATCH (n:V) WHERE n.g IN $a OR n.q IN $b RETURN n.q LIMIT 3":        60, // of the 400 listed about half pass
		"MATCH (n:V) WHERE n.g IN $a OR n.q IN $b RETURN n.q SKIP 2 LIMIT 3": 60,
		"RETURN EXISTS { (n:V {g: 1}) } AS found":                            1,
		"MATCH (e:E {q: -1}) WHERE EXISTS { (n:V {g: 1}) } RETURN e.q":       1,
	} {
		reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), statement, map[string]interface{}{"a": []interface{}{int64(0)}, "b": []interface{}{int64(1)}})
		require.NoError(t, err, statement)
		require.NotEmpty(t, result.Rows, statement)
		require.LessOrEqual(t, reads.sought(), read, statement)
	}
}

// Behind an UNWIND a LIMIT ends the making of the rows: no value is worked out for a row
// that nobody asks for. A write in between is done for every row all the same.
func TestLimitEndsAnUnwind(t *testing.T) {
	exec := finalReadStore(t)
	for _, test := range []struct {
		statement string
		rows      [][]interface{}
		written   int64
	}{
		{"UNWIND [1, 0] AS s UNWIND range(1, 2, s) AS x RETURN x LIMIT 1", [][]interface{}{{int64(1)}}, 0},
		// Neo4j ends the next two with a division by zero: it works out the list of the next
		// row before the LIMIT ends the statement. Here that row is not made.
		{"UNWIND [1, 0] AS s UNWIND [10 / s] AS x RETURN x LIMIT 1", [][]interface{}{{int64(10)}}, 0},
		{"UNWIND [1, 0] AS s UNWIND [10 / s] AS x WITH x LIMIT 1 RETURN x", [][]interface{}{{int64(10)}}, 0},
		{"UNWIND [1, 0] AS s UNWIND [10 / s] AS x WITH x WHERE x > 0 RETURN x LIMIT 1", [][]interface{}{{int64(10)}}, 0},
		{"UNWIND range(1, 9) AS x WITH x WHERE x > 5 RETURN x SKIP 1 LIMIT 2", [][]interface{}{{int64(7)}, {int64(8)}}, 0},
		{"UNWIND [3, 1, 2] AS x RETURN x ORDER BY x LIMIT 1", [][]interface{}{{int64(1)}}, 0},
		{"UNWIND [1, 1, 2] AS x RETURN DISTINCT x LIMIT 2", [][]interface{}{{int64(1)}, {int64(2)}}, 0},
		{"UNWIND [1, 1, 2] AS x WITH DISTINCT x LIMIT 2 RETURN x", [][]interface{}{{int64(1)}, {int64(2)}}, 0},
		{"UNWIND [1, 1, 2] AS x RETURN count(x) AS n LIMIT 1", [][]interface{}{{int64(3)}}, 0},
		{"UNWIND [1, 1, 2] AS x WITH count(x) AS n LIMIT 1 RETURN n", [][]interface{}{{int64(3)}}, 0},
		{"UNWIND range(1, 9) AS x WITH x LIMIT 3 WHERE x > 2 RETURN x", [][]interface{}{{int64(3)}}, 0},
		{"UNWIND range(1, 9) AS x RETURN x LIMIT 0", [][]interface{}{}, 0},
		{"UNWIND [1, 2, 3] AS s CREATE (:Y {s: s}) RETURN s LIMIT 1", [][]interface{}{{int64(1)}}, 3},
		{"UNWIND [1, 2, 3] AS s CREATE (y:Y {s: s}) WITH y UNWIND [1, 2] AS k RETURN k LIMIT 1", [][]interface{}{{int64(1)}}, 3},
		{"UNWIND [1, 2, 3] AS s CREATE (y:Y {s: s}) WITH y UNWIND [1, 2] AS k CREATE (:Y) RETURN k LIMIT 1", [][]interface{}{{int64(1)}}, 9},
		{"UNWIND [1, 2, 3] AS s CALL (s) { CREATE (:Y {s: s}) } RETURN s LIMIT 1", [][]interface{}{{int64(1)}}, 3},
		{"UNWIND [1, 2, 3] AS s UNWIND [1, 2] AS k WITH s, k LIMIT 2 CREATE (:Y {s: s}) RETURN s", [][]interface{}{{int64(1)}, {int64(1)}}, 2},
	} {
		result, err := exec.Execute(t.Context(), test.statement, nil)
		require.NoError(t, err, test.statement)
		require.Equal(t, test.rows, result.Rows, test.statement)
		written, err := exec.Execute(t.Context(), "MATCH (y:Y) DETACH DELETE y RETURN count(y) AS n", nil)
		require.NoError(t, err)
		require.Equal(t, test.written, written.Rows[0][0], test.statement)
	}
}

// RETURN and WITH work out their items only for the rows that their LIMIT lets through.
func TestLimitEndsTheProjection(t *testing.T) {
	exec := finalReadStore(t)
	one := [][]interface{}{{int64(10)}}
	for _, test := range []struct {
		statement string
		rows      [][]interface{}
		written   int64
	}{
		{"UNWIND [1, 0] AS s RETURN size(range(1, 3, s)) AS v LIMIT 1", [][]interface{}{{int64(3)}}, 0},
		{"UNWIND [1, 0] AS s RETURN range(1, 3, s)[0] AS v LIMIT 1", [][]interface{}{{int64(1)}}, 0},
		{"RETURN size(range(1, 3, 0)) LIMIT 0", [][]interface{}{}, 0}, {"RETURN 10 / 0 LIMIT 0", [][]interface{}{}, 0}, {"RETURN count(*) AS n LIMIT 1", [][]interface{}{{int64(1)}}, 0}, {"RETURN 7 AS n ORDER BY n LIMIT 1", [][]interface{}{{int64(7)}}, 0}, {"WITH 0 AS s RETURN 10 / s LIMIT 0", [][]interface{}{}, 0}, {"WITH 0 AS s WITH 10 / s AS v LIMIT 0 RETURN v", [][]interface{}{}, 0},
		{"UNWIND [1, 0] AS s RETURN 10 / s AS v LIMIT 1", one, 0}, {"UNWIND [1, 0] AS s RETURN 10 / s AS v LIMIT 0", [][]interface{}{}, 0},
		{"UNWIND [1, 0] AS s WITH 10 / s AS v LIMIT 1 RETURN v", one, 0}, {"UNWIND [1, 0] AS s WITH 10 / s AS v LIMIT 0 RETURN v", [][]interface{}{}, 0},
		{"UNWIND [1, 0] AS s WITH 10 / s AS v LIMIT 1 WHERE v > 0 RETURN v", one, 0}, {"CALL { UNWIND [1, 0] AS s RETURN 10 / s AS v LIMIT 1 } RETURN v", one, 0},
		{"UNWIND [1, 0] AS s RETURN 10 / s AS v LIMIT 1 UNION ALL RETURN 7 AS v", [][]interface{}{{int64(10)}, {int64(7)}}, 0}, {"UNWIND [1, 0] AS s RETURN *, 10 / s AS v LIMIT 1", [][]interface{}{{int64(1), int64(10)}}, 0},
		{"UNWIND [1, 2, 3] AS s WITH collect(s) AS l UNWIND l AS s RETURN s SKIP 1 LIMIT 1", [][]interface{}{{int64(2)}}, 0},
		{"UNWIND [1, 0] AS s CREATE (:Y {s: s}) RETURN 10 / s AS v LIMIT 1", one, 2}, {"UNWIND [1, 0] AS s CREATE (:Y {s: s}) WITH 10 / s AS v LIMIT 1 RETURN v", one, 2},
		{"UNWIND [1, 2, 3] AS s CREATE (:Y {s: s}) RETURN s LIMIT 0", [][]interface{}{}, 3}, {"UNWIND [1, 2, 3] AS s MERGE (y:Y {s: s}) RETURN y.s LIMIT 1", [][]interface{}{{int64(1)}}, 3},
		{"UNWIND [1, 2, 3] AS s CREATE (y:Y {s: s}) SET y.t = 1 RETURN y.t LIMIT 1", [][]interface{}{{int64(1)}}, 3}, {"UNWIND [1, 2, 3] AS s FOREACH (i IN [1, 2] | CREATE (:Y {s: i})) RETURN s LIMIT 1", [][]interface{}{{int64(1)}}, 6},
	} {
		result, err := exec.Execute(t.Context(), test.statement, nil)
		require.NoError(t, err, test.statement)
		require.Equal(t, test.rows, result.Rows, test.statement)
		written, err := exec.Execute(t.Context(), "MATCH (y:Y) DETACH DELETE y RETURN count(y) AS n", nil)
		require.NoError(t, err)
		require.Equal(t, test.written, written.Rows[0][0], test.statement)
	}
	// An order, DISTINCT and an aggregate need every row.
	for _, statement := range []string{"UNWIND [1, 0] AS s RETURN DISTINCT 10 / s AS v LIMIT 1", "UNWIND [1, 0] AS s RETURN count(10 / s) AS v LIMIT 1", "UNWIND [1, 0] AS s RETURN 10 / s AS v"} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.Error(t, err, statement)
	}
}
