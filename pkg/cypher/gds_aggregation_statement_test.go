package cypher

import (
	"context"
	"fmt"
	"sync"
	"testing"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// newGDSStatementExecutor is an executor over an empty database of its own; the
// projections that a test leaves there are removed with it.
func newGDSStatementExecutor(t *testing.T, database string) *StorageExecutor {
	t.Helper()
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), database))
	t.Cleanup(func() {
		projectionsMu.Lock()
		defer projectionsMu.Unlock()
		for key, projection := range graphProjections {
			if projection.Database == database {
				delete(graphProjections, key)
			}
		}
	})
	return exec
}

func gdsStatementRows(t *testing.T, exec *StorageExecutor, ctx context.Context, query string) [][]interface{} {
	t.Helper()
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err, query)
	return result.Rows
}

// The graph is built row by row and enters the catalog only when every row was
// good: a bad row in the middle, wherever it fails, leaves nothing behind.
func TestGDSAggregationFailingRowRegistersNothing(t *testing.T) {
	exec := newGDSStatementExecutor(t, "aggfail")
	for name, query := range map[string]string{
		"node":                  "UNWIND [1, 2, null, 4] AS i RETURN gds.graph.project('half', i, 9)",
		"node property":         "UNWIND range(1, 9) AS i RETURN gds.graph.project('half', i, 9, {sourceNodeProperties: {x: CASE i WHEN 5 THEN 'text' ELSE i END}, targetNodeProperties: null})",
		"relationship property": "UNWIND range(1, 9) AS i RETURN gds.graph.project('half', i, 9, {relationshipProperties: {w: CASE i WHEN 5 THEN [1] ELSE i END}})",
		"expression":            "UNWIND [1, 2, 0, 4] AS i RETURN gds.graph.project('half', 4 / i, 9)",
		"undirected type":       "UNWIND range(1, 9) AS i RETURN gds.graph.project('half', i, 9, {relationshipType: 'R'}, {undirectedRelationshipTypes: ['S']})",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := exec.Execute(t.Context(), query, nil)
			require.Error(t, err)
			require.False(t, gdsProjectionPublished(exec, "half"))
		})
	}
	// The name is free: the same statement without the bad row takes it.
	require.Equal(t, int64(3), gdsStatementRows(t, exec, t.Context(), "UNWIND [1, 2] AS i RETURN gds.graph.project('half', i, 9).nodeCount")[0][0])
}

// A cancelled statement returns its cancellation and registers nothing,
// wherever it stood: in the rows, while the graph is finished, or right before
// it would enter the catalog.
func TestGDSAggregationCancelledRegistersNothing(t *testing.T) {
	exec := newGDSStatementExecutor(t, "aggcancel")
	ctx, cancel := context.WithCancel(t.Context())
	rows := 0
	state := pipelineAggregateState{name: gdsProjectAggregate, expression: "'g', i, i + 1"}
	for ; rows < 3000; rows++ {
		require.True(t, state.add(ctx, exec, pipelineRow{"i": int64(rows)}))
	}
	cancel()
	_, err := state.graph.publish(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, gdsProjectionPublished(exec, "g"))

	const query = "UNWIND range(1, 20000) AS i RETURN gds.graph.project('g', i, i + 1, {}, {undirectedRelationshipTypes: ['*']}).nodeCount"
	stopped := 0
	for _, at := range []int{50, 5000, 20000, 40000} {
		ctx, cancel := newCancelAtErrContext(at)
		_, err := exec.Execute(ctx, query, nil)
		if ctx.Context.Err() != nil {
			stopped++
			require.ErrorIs(t, err, context.Canceled, "observation %d", at)
			require.False(t, gdsProjectionPublished(exec, "g"), "observation %d", at)
		} else if err == nil {
			gdsStatementRows(t, exec, t.Context(), "CALL gds.graph.drop('g')")
		}
		cancel()
	}
	require.GreaterOrEqual(t, stopped, 2, "the statement was cancelled while it ran")
	require.Equal(t, int64(20001), gdsStatementRows(t, exec, t.Context(), query)[0][0])
}

// A name that is taken is refused with GDS's message for the aggregation, and
// the graph that has it stays as it was, whichever way it was made.
func TestGDSAggregationTakenName(t *testing.T) {
	exec := newGDSStatementExecutor(t, "aggtaken")
	gdsStatementRows(t, exec, t.Context(), "CREATE (:N)")
	gdsStatementRows(t, exec, t.Context(), "CALL gds.graph.project('native', 'N', '*')")
	gdsStatementRows(t, exec, t.Context(), "RETURN gds.graph.project('rows', 1, 2)")
	for _, name := range []string{"native", "rows"} {
		_, err := exec.Execute(t.Context(), "UNWIND range(1, 5) AS i RETURN gds.graph.project('"+name+"', i, 9)", nil)
		require.ErrorContains(t, err, "Graph "+name+" already exists")
	}
	require.Equal(t, [][]interface{}{{"native", int64(1)}, {"rows", int64(2)}},
		gdsStatementRows(t, exec, t.Context(), "CALL gds.graph.list() YIELD graphName, nodeCount RETURN graphName, nodeCount ORDER BY graphName"))
}

// Of statements that project the same name at once exactly one succeeds, and
// the catalog holds that one's graph whole.
func TestGDSAggregationSameNameAtOnce(t *testing.T) {
	exec := newGDSStatementExecutor(t, "aggrace")
	const statements = 8
	counts, failures := make([]int64, statements), make([]error, statements)
	var start, done sync.WaitGroup
	start.Add(1)
	for i := 0; i < statements; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			start.Wait()
			result, err := exec.Execute(t.Context(), fmt.Sprintf("UNWIND range(1, %d) AS i RETURN gds.graph.project('one', i, 0).nodeCount", 100+i), nil)
			if failures[i] = err; err == nil {
				counts[i] = result.Rows[0][0].(int64)
			}
		}()
	}
	start.Done()
	done.Wait()
	winner := int64(0)
	for i, err := range failures {
		if err != nil {
			require.ErrorContains(t, err, "Graph one already exists")
			continue
		}
		require.Zero(t, winner, "two statements projected one name")
		winner = counts[i]
	}
	require.NotZero(t, winner)
	require.Equal(t, [][]interface{}{{winner, winner - 1}},
		gdsStatementRows(t, exec, t.Context(), "CALL gds.graph.list('one') YIELD nodeCount, relationshipCount RETURN nodeCount, relationshipCount"))
}

// Without rows the aggregation is null and makes no graph; with a grouping key
// there is no group and no row either.
func TestGDSAggregationWithoutRows(t *testing.T) {
	exec := newGDSStatementExecutor(t, "aggempty")
	require.Equal(t, [][]interface{}{{nil}}, gdsStatementRows(t, exec, t.Context(), "UNWIND [] AS i RETURN gds.graph.project('none', i, i) AS g"))
	require.Equal(t, [][]interface{}{{nil}}, gdsStatementRows(t, exec, t.Context(), "MATCH (n:Missing) WITH gds.graph.project('none', n, n) AS g RETURN g.graphName"))
	require.Empty(t, gdsStatementRows(t, exec, t.Context(), "UNWIND [] AS i RETURN i, gds.graph.project('none', i, i) AS g"))
	require.False(t, gdsProjectionPublished(exec, "none"))
}

// The function needs what the procedure gds.graph.project needs: the write
// right, and no read-only transaction. EXPLAIN projects nothing.
func TestGDSAggregationAccessAsTheProcedure(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		exec := newGDSStatementExecutor(t, "aggaccess")
		gdsStatementRows(t, exec, t.Context(), "CREATE (:N)")
		const procedure, function = "CALL gds.graph.project('g', 'N', '*') YIELD graphName RETURN graphName", "MATCH (n:N) RETURN gds.graph.project('g', n) AS g"
		for name, query := range map[string]string{
			"procedure": procedure, "function": function,
			"escaped function": "MATCH (n:N) RETURN `gds`.graph.`project`('g', n) AS g",
			"function in WITH": "MATCH (n:N) WITH gds.graph.project('g', n) AS g RETURN g",
			"function in CALL": "CALL { MATCH (n:N) RETURN gds.graph.project('g', n) AS g } RETURN g",
			"nested statement": "CALL apoc.cypher.run(\"MATCH (n:N) RETURN gds.graph.project('g', n) AS g\", {}) YIELD value RETURN value",
		} {
			t.Run(name, func(t *testing.T) {
				_, err := exec.Execute(WithReadOnlyStatements(t.Context()), query, nil)
				require.Error(t, err)
				code, _ := nornicerrors.Neo4jStatus(err)
				require.Equal(t, "Neo.ClientError.Statement.AccessMode", code)
				require.Error(t, AuthorizeReadOnlyQuery(t.Context(), query))
				reader := WithPermissionChecker(t.Context(), func(permission string) bool { return permission == "read" })
				_, err = exec.Execute(reader, query, nil)
				var denied *PermissionDeniedError
				require.ErrorAs(t, err, &denied)
				require.Equal(t, "write", denied.Permission)
				require.False(t, gdsProjectionPublished(exec, "g"))
				_, err = exec.Execute(t.Context(), "EXPLAIN "+query, nil)
				require.NoError(t, err)
				require.False(t, gdsProjectionPublished(exec, "g"), "EXPLAIN runs nothing")
				gdsStatementRows(t, exec, t.Context(), query)
				require.True(t, gdsProjectionPublished(exec, "g"))
				gdsStatementRows(t, exec, t.Context(), "CALL gds.graph.drop('g')")
			})
		}
		requirements := QueryPermissionRequirements(t.Context(), function, RawSource)
		require.Equal(t, QueryPermissionRequirements(t.Context(), procedure, RawSource).Write, requirements.Write)
		policy, err := readRemoteStatementPolicy(t.Context(), function)
		require.NoError(t, err)
		require.Equal(t, storage.RemoteAccessWrite, policy.AccessMode, "a remote database runs it in write mode")
		require.False(t, QueryPermissionRequirements(t.Context(), "RETURN gds.graph.exists('g')", RawSource).Write)
		require.NoError(t, validateKnownFunctions(t.Context(), "RETURN gds.graph.project('g', 1) AS a, gds.graph.projectX"), "a property of a longer name is no call")
	})
}

// Nodes of two databases of a composite one that have the same id stay two
// nodes.
func TestGDSAggregationOverConstituents(t *testing.T) {
	exec, _ := newCompositeIdentityExecutor(t, false)
	t.Cleanup(func() {
		_, _ = exec.Execute(context.Background(), "USE comp.one CALL gds.graph.drop('both', false)", nil)
	})
	const both = "USE comp CALL { USE comp.one MATCH (n:P)-[:R]->(z:Q) RETURN n, z } CALL { USE comp.two MATCH (m:P)-[:R]->(y:Q) RETURN m, y } "
	result, err := exec.Execute(t.Context(), both+"UNWIND [[n, z], [m, y], [m, z]] AS pair RETURN gds.graph.project('both', pair[0], pair[1]) AS g", nil)
	require.NoError(t, err)
	graph := result.Rows[0][0].(map[string]interface{})
	require.Equal(t, int64(4), graph["nodeCount"])
	require.Equal(t, int64(3), graph["relationshipCount"])
}

// The projection is one statement with what it wrote: it sees its own writes,
// and inside an explicit transaction the uncommitted ones.
func TestGDSAggregationSeesItsOwnWrites(t *testing.T) {
	exec := newGDSStatementExecutor(t, "aggwrites")
	const query = "UNWIND range(1, 3) AS i CREATE (s:W {v: i})-[:R {w: i}]->(t:W {v: -i}) SET s.v = s.v * 10 WITH s, t " +
		"RETURN gds.graph.project($name, s, t, {sourceNodeProperties: {v: s.v}, targetNodeProperties: {v: t.v}}) AS g"
	result, err := exec.Execute(t.Context(), query, map[string]interface{}{"name": "auto"})
	require.NoError(t, err)
	require.Equal(t, int64(6), result.Rows[0][0].(map[string]interface{})["nodeCount"])
	require.Equal(t, 6, result.Stats.NodesCreated)
	projection, err := lookupGraphProjection(t.Context(), "aggwrites", "auto")
	require.NoError(t, err)
	values := map[interface{}]bool{}
	for _, properties := range projection.NodeProperties {
		values[properties["v"]] = true
	}
	require.Equal(t, map[interface{}]bool{int64(10): true, int64(20): true, int64(30): true, int64(-1): true, int64(-2): true, int64(-3): true}, values)

	for _, step := range []string{"BEGIN", "CREATE (:Tx)-[:R]->(:Tx)", "MATCH (s:Tx)-[:R]->(t) RETURN gds.graph.project('open', s, t)", "ROLLBACK"} {
		_, err := exec.Execute(t.Context(), step, nil)
		require.NoError(t, err, step)
	}
	require.True(t, gdsProjectionPublished(exec, "open"), "the catalog is no part of the transaction, as for the procedure")
}

// While the statement reads, another one changes every node and relationship and
// adds some: the graph still holds one state of the database, the one before.
func TestGDSAggregationReadsOneState(t *testing.T) {
	exec := newGDSStatementExecutor(t, "aggstate")
	gdsStatementRows(t, exec, t.Context(), "UNWIND range(1, 300) AS i CREATE (:S {i: i, v: 1})-[:R {w: 1}]->(:T {v: 1})")
	previous, calls := PluginFunctionLookup, 0
	t.Cleanup(func() { PluginFunctionLookup = previous })
	PluginFunctionLookup = checkedTestLookup(func(name string) (interface{}, bool) {
		if name != "audit.othersWrite" {
			return nil, false
		}
		return func(value interface{}) interface{} {
			if calls++; calls == 10 {
				_, err := NewStorageExecutor(exec.storage).Execute(context.Background(), "MATCH (s:S)-[r:R]->(t:T) SET s.v = 2, t.v = 2, r.w = 2 CREATE (s)-[:R {w: 2}]->(:T {v: 2})", nil)
				require.NoError(t, err)
			}
			return value
		}, true
	})
	project := func(name string) (weights, values map[interface{}]int) {
		gdsStatementRows(t, exec, t.Context(), "MATCH (s:S) WHERE audit.othersWrite(s.i) > 0 MATCH (s)-[r:R]->(t:T) "+
			"RETURN gds.graph.project('"+name+"', s, t, {sourceNodeProperties: {v: s.v}, targetNodeProperties: {v: t.v}, relationshipProperties: {w: r.w}})")
		projection, err := lookupGraphProjection(t.Context(), "aggstate", name)
		require.NoError(t, err)
		weights, values = map[interface{}]int{}, map[interface{}]int{}
		for _, relationship := range projection.Relationships {
			weights[relationship.Properties["w"]]++
		}
		for _, properties := range projection.NodeProperties {
			values[properties["v"]]++
		}
		return weights, values
	}
	weights, values := project("before")
	require.GreaterOrEqual(t, calls, 10, "the other statement wrote while this one read")
	require.Equal(t, map[interface{}]int{1.0: 300}, weights)
	require.Equal(t, map[interface{}]int{int64(1): 600}, values)
	weights, values = project("after")
	require.Equal(t, map[interface{}]int{2.0: 600}, weights)
	require.Equal(t, map[interface{}]int{int64(2): 900}, values)
}

// The graph's memory counts against the statement's limit, and a statement over
// the limit registers nothing.
func TestGDSAggregationMemoryIsCounted(t *testing.T) {
	t.Cleanup(func() { ConfigureTransactionMemory(0, TransactionMemoryLimits{}) })
	exec := newGDSStatementExecutor(t, "aggmemory")
	const query = "UNWIND range(1, 40000) AS i RETURN gds.graph.project('big', i, i + 1, {relationshipProperties: {w: 1.0}}).nodeCount"
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	_, err := exec.Execute(t.Context(), query, nil)
	require.ErrorContains(t, err, "db.memory.transaction.max")
	require.False(t, gdsProjectionPublished(exec, "big"))
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	require.Equal(t, int64(40001), gdsStatementRows(t, exec, t.Context(), query)[0][0])
}

// PROFILE counts the catalog lookup, with nothing unobserved.
func TestProfileGDSAggregation(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec, _ := newProfileRuntimeTestExecutor(t, "CREATE (a:P {id:1}), (b:P {id:2}), (a)-[:K]->(b)")
		gdsOwnProjections(t, exec, "profile-aggregation")
		requireGDSCatalogLookup(t, exec, "MATCH (s:P)-[:K]->(t) RETURN gds.graph.project('profile-aggregation', s, t).nodeCount AS n", 0)
	})
}

// requireGDSCatalogLookup profiles query, which looks one graph up and finds
// found of it.
func requireGDSCatalogLookup(t *testing.T, exec *StorageExecutor, query string, found int64) {
	t.Helper()
	result, err := exec.Execute(t.Context(), "PROFILE "+query, nil)
	require.NoError(t, err, query)
	plan := executionPlanFromResult(t, result)
	require.Empty(t, plan.Unobserved, query)
	lookup := planOperatorOfType(plan.Root, profileKindGraphCatalogSeek)
	require.NotNil(t, lookup, query)
	require.EqualValues(t, found, lookup.ActualRows, query)
	require.EqualValues(t, 1, lookup.DBHits, query)
}

// The node arguments are read for their identity only, so a projection of whole
// documents doesn't load their bodies; what dataConfig names is loaded.
func TestGDSAggregationReadsNodeHeaders(t *testing.T) {
	for expression, properties := range map[string][]string{
		"gds.graph.project('g', s, t)": {},
		"gds.graph.project('g', s, t, {sourceNodeProperties: {x: s.x}, targetNodeProperties: null})": {"x"},
	} {
		var demand nodeHeaderDemand
		require.Equal(t, properties, parsePipelineNodePredicateProperties(t.Context(), "s", expression, nil, &demand), expression)
		require.True(t, demand.identity, expression)
	}
	require.Nil(t, parsePipelineNodePredicateProperties(t.Context(), "s", "gds.graph.project('g', t, t, {sourceNodeProperties: properties(s), targetNodeProperties: null})", nil))
}
