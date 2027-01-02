package cypher

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// Two SET clauses with the same text in one statement each write what their own part of it
// has read. #2533 reads equal text once for each statement; #2550 asks that every piece of a
// SET has its place in its own clause.
func TestEqualSetClausesInOneStatement(t *testing.T) {
	const block = "CALL (rows) { UNWIND rows AS x MATCH (n:Item {id: x.id}) WITH x, n, COUNT { (n)-->() } AS c SET n.c = c RETURN collect(x.id) AS "
	for _, test := range []struct {
		name, statement string
		stored          []interface{}
	}{
		{"two subqueries", "WITH $rows AS rows " + block + "p } " + block + "q } RETURN p, q", []interface{}{int64(1), int64(0)}},
		{"a subquery, then the statement around it", "WITH $rows AS rows " + block + "p } MATCH (n:Item) WITH n, count(*) AS c, p SET n.c = c RETURN p", []interface{}{int64(1), int64(1)}},
		{"a statement, then a subquery in it", "MATCH (n:Item) WITH n, count(*) AS c SET n.c = c WITH count(*) AS k, $rows AS rows " + block + "p } RETURN p", []interface{}{int64(1), int64(0)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
			_, err := exec.Execute(t.Context(), "CREATE (a:Item {id: 'a'})-[:TO]->(b:Item {id: 'b'})", nil)
			require.NoError(t, err)
			params := map[string]interface{}{"rows": []interface{}{map[string]interface{}{"id": "a"}, map[string]interface{}{"id": "b"}}}
			for range 2 {
				_, err = exec.Execute(t.Context(), test.statement, params)
				require.NoError(t, err)
				result, err := exec.Execute(t.Context(), "MATCH (n:Item) RETURN n.c ORDER BY n.id", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{test.stored[0]}, {test.stored[1]}}, result.Rows)
			}
		})
	}
}

// The clauses of a body have places of their own, also when the body only writes and the
// clause around it is the one whose reads are checked.
func TestWritingBodiesBesideACheckedClause(t *testing.T) {
	const read = "MATCH (s:Counted) WITH count(s) AS c MATCH (m:Doc {id: 'm'}) "
	forEachParser(t, func(t *testing.T) {
		for _, test := range []struct {
			text string
			want []interface{}
		}{
			{"CALL (m, c) { SET m.copy = c } SET m.flag = 1", []interface{}{int64(2), int64(1), nil}},
			{"CALL (m, c) { SET m.copy = c } SET m.copy = c", []interface{}{int64(2), nil, nil}},
			{"CALL (m, c) { SET m.copy = c   SET m.flag = c } SET m.more = c", []interface{}{int64(2), int64(2), int64(2)}},
			{"CALL (m, c) { MERGE (n:Doc {id: 'm'}) ON MATCH SET n.copy = c  ON MATCH SET n.flag = n.copy } SET m.more = c", []interface{}{int64(2), int64(2), int64(2)}},
			{"CALL (m, c) { WITH m, c + 1 AS d SET m.copy = d } SET m.more = c", []interface{}{int64(3), nil, int64(2)}},
			{"CALL (m, c) { FOREACH (i IN [1, 2] | SET m.copy = c + i) } SET m.more = c", []interface{}{int64(4), nil, int64(2)}},
			{"CALL (c) { MATCH (n:Doc {id: 'm'}) SET n['copy'] = c } SET m.more = c", []interface{}{int64(2), nil, int64(2)}},
			{"FOREACH (i IN [1] | SET m.copy = c) SET m.flag = 1", []interface{}{int64(2), int64(1), nil}},
			{"FOREACH (i IN [1] | SET m.copy = c) SET m.copy = c", []interface{}{int64(2), nil, nil}},
			{"FOREACH (i IN [1, 2] | SET m.copy = c   SET m.flag = i) FOREACH (i IN [1] | SET m.copy = c) SET m.more = c", []interface{}{int64(2), int64(2), int64(2)}},
			{"FOREACH (i IN [1] | CREATE (:$('N' + toString(c)))   CREATE (:$('N' + toString(c)))) SET m.more = c", []interface{}{nil, nil, int64(2)}},
			{"FOREACH (i IN [1] | REMOVE m['ol' + 'd']) SET m.more = c", []interface{}{nil, nil, int64(2)}},
		} {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
			_, err := exec.Execute(t.Context(), "CREATE (:Doc {id: 'm', old: 1}), (:Counted), (:Counted)", nil)
			require.NoError(t, err)
			_, err = exec.Execute(t.Context(), read+test.text, nil)
			require.NoError(t, err, test.text)
			result, err := exec.Execute(t.Context(), "MATCH (m:Doc) RETURN m.copy, m.flag, m.more", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{test.want}, result.Rows, test.text)
		}
	})
}

// equalWrites are the clauses that write a value c that their block has counted.
var equalWrites = []struct{ name, text string }{
	{"property", "SET m.copy = c"},
	{"entries", "SET m += {copy: c}"},
	{"no entries", "SET m += {}, m.copy = c"},
	{"all properties", "SET m = {id: 'm', copy: c}"},
	{"several items", "SET m.flag = 1, m.copy = c, m += {more: c}"},
	{"equal values", "SET m.flag = c, m.copy = c"},
	{"clauses in a row", "SET m.flag = 1 SET m.copy = c"},
	{"clauses with a comment between", "SET m.flag = 1 /* a, b */ SET m.copy = /* c */ c"},
	{"clauses apart", "SET m.copy = c WITH m, c SET m.copy = c"},
	{"label", "SET m:Flag, m.copy = c"},
	{"computed label", "SET m:$('L' + toString(c))"},
	{"computed key", "SET m[ 'k' + toString(c) ] = 1"},
	{"quoted names", "SET m.`a b` = c, m . copy  =  c "},
	{"letters outside ASCII", "SET m.größe = 'grün €😀', m.`naïve ü` = c"},
	{"list", "SET m.copy = [x IN [1, 2] | x + c]"},
	{"case", "SET m.copy = CASE WHEN c > 0 THEN c ELSE 0 END"},
	{"found", "MERGE (n:Doc {id: 'm'}) ON MATCH SET n.copy = c"},
	{"created, two actions", "MERGE (n:Kept {id: 'z' + toString(c)}) ON CREATE SET n.copy = c ON CREATE SET n.again = n.copy + c"},
	{"parameters", "SET m += $map, m.copy = c, m.value = $value"},
	{"operators", "SET m.copy = c / 1, m.flag = 2 * c"},
	{"found, two actions", "MERGE (n:Doc {id: 'm'}) ON MATCH SET n.flag = 1 ON CREATE SET n.new = c ON MATCH SET n.copy = c"},
	{"created", "MERGE (n:Kept {id: 'z' + toString(c)}) ON CREATE SET n.copy = c ON MATCH SET n.again = c"},
	{"created with a computed label", "MERGE (n:$(m.id) {id: 'z' + toString(c)}) ON CREATE SET n.copy = c ON MATCH SET n.again = c"},
	{"created, label counted", "MERGE (n:$('K' + toString(c)) {id: 'z'})"},
	{"relationship", "MERGE (m)-[r:TO]->(m) ON CREATE SET r.copy = c ON MATCH SET r.again = c"},
	{"path", "MERGE (m)-[:TO]->(n:Kept {id: 'z'})<-[:TO]-(o:Kept {id: 'y'}) ON CREATE SET n.copy = c ON MATCH SET n.again = c"},
	{"path that reads itself", "MERGE (a:Kept {v: 1})-[:TO]->(b:Kept {v: a.v + c, w: a.v})"},
	{"loop", "FOREACH (x IN [1] | SET m.copy = c)"},
	{"new nodes", "CREATE (:Kept {v: c}) CREATE (:$('K' + toString(c)))"},
	{"removed key", "REMOVE m['k' + toString(c)]"},
	{"removed label", "REMOVE m:$('L' + toString(c))"},
}

var equalWritesParameters = map[string]interface{}{"map": map[string]interface{}{"z": int64(1)}, "value": int64(5)}

const equalWritesRead = "MATCH (s:Counted) WITH count(s) AS c MATCH (m:Doc {id: 'm'}) "

// Equal clauses in one block, and actions of one MERGE, need no subquery around them.
func TestEqualSetClausesInOneBlock(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
		_, err := exec.Execute(t.Context(), "CREATE (:Doc {id: 'm'}), (:Counted), (:Counted)", nil)
		require.NoError(t, err)
		for _, test := range []struct {
			text string
			want []interface{}
		}{
			{"SET m.copy = c WITH m, c SET m.copy = c RETURN m.copy", []interface{}{int64(2)}},
			{"SET m.copy = c WITH m, c + 1 AS c SET m.copy = c RETURN m.copy", []interface{}{int64(3)}},
			{"MERGE (k:Kept {id: c}) ON CREATE SET k.v = c ON CREATE SET k.w = k.v + c RETURN k.v, k.w", []interface{}{int64(2), int64(4)}},
			{"MERGE (k:Doc {id: 'm'}) ON MATCH SET k.v = c ON MATCH SET k.w = k.v + c RETURN k.v, k.w", []interface{}{int64(2), int64(4)}},
			{"MERGE (a:P {v: c})-[:TO]->(b:Q {v: a.v + c, w: a.v}) RETURN b.v, b.w", []interface{}{int64(4), int64(2)}},
			{"MERGE (a:$('P' + toString(c)) {v: c})-[:TO]->(b:$('Q' + toString(c)) {v: a.v + c}) RETURN b.v, labels(b)[0]", []interface{}{int64(4), "Q2"}},
			{"MERGE (a:R {v: c})-[:TO]->(:R {k: 1, v: a.v + c}) RETURN a.v", []interface{}{int64(2)}},
		} {
			result, err := exec.Execute(t.Context(), equalWritesRead+test.text, nil)
			require.NoError(t, err, test.text)
			require.Equal(t, [][]interface{}{test.want}, result.Rows, test.text)
		}
	})
}

func equalWritesState(t *testing.T, exec *StorageExecutor) [][]interface{} {
	t.Helper()
	result, err := exec.Execute(t.Context(), "MATCH (n) OPTIONAL MATCH (n)-[r]->() WITH labels(n) AS l, properties(n) AS p, collect(properties(r)) AS r RETURN l, p, r ORDER BY l[0], toString(p.id), p.copy, p.v", nil)
	require.NoError(t, err)
	return result.Rows
}

// A block that a statement holds twice leaves what two statements with the block leave.
func TestEqualWritingBlocksWriteLikeTwoStatements(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		for _, form := range equalWrites {
			t.Run(form.name, func(t *testing.T) {
				block := equalWritesRead + form.text
				start := func() *StorageExecutor {
					exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
					_, err := exec.Execute(t.Context(), "CREATE (:Doc:L2 {id: 'm', k2: 1}), (:Counted), (:Counted)", nil)
					require.NoError(t, err)
					return exec
				}
				single := start()
				for range 4 {
					_, err := single.Execute(t.Context(), "CALL () { "+block+" } RETURN 1 AS one", equalWritesParameters)
					require.NoError(t, err)
				}
				want := equalWritesState(t, single)
				for name, statement := range map[string]string{
					"blocks":  "CALL () { " + block + " } CALL () { " + block + " } RETURN 1 AS one",
					"union":   "CALL () { " + block + " RETURN 1 AS p UNION ALL " + block + " RETURN 2 AS p } RETURN count(p) AS n",
					"rows":    "UNWIND [1, 2] AS i CALL (i) { " + block + " } RETURN count(i) AS n",
					"profile": "PROFILE CALL () { " + block + " } CALL () { " + block + " } RETURN 1 AS one",
				} {
					for _, explicit := range []bool{false, true} {
						exec := start()
						if explicit {
							_, err := exec.Execute(t.Context(), "BEGIN", nil)
							require.NoError(t, err)
						}
						for range 2 {
							_, err := exec.Execute(t.Context(), statement, equalWritesParameters)
							require.NoError(t, err, statement)
						}
						if explicit {
							_, err := exec.Execute(t.Context(), "COMMIT", nil)
							require.NoError(t, err, statement)
						}
						require.Equal(t, want, equalWritesState(t, exec), "%s, transaction %v", name, explicit)
					}
				}
			})
		}
	})
}

// A count that another client has changed ends the statement in a conflict, whichever of
// the equal clauses writes it.
func TestEqualWritingBlocksKeepTheirReads(t *testing.T) {
	const merge = "MERGE (k:Doc {id: 'key-b'}) SET k.taken = coalesce(k.taken, 0) + 1"
	for _, form := range equalWrites {
		switch form.name {
		case "loop", "removed key", "removed label":
			continue // a FOREACH and a REMOVE have no check of derived values, in a single block either
		}
		for _, order := range [][]string{{"Counted"}, {"Counted", "Steady"}, {"Steady", "Counted"}, {"Steady", "Steady"}} {
			t.Run(form.name+"/"+strings.Join(order, " then "), func(t *testing.T) {
				ctx := t.Context()
				setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id: 'n', x: 0}), (:Doc {id: 'm'}), (:Doc {id: 'key-b', taken: 0}), (:Steady)"})
				for _, statement := range []string{merge, "CREATE (:Counted)", "COMMIT"} {
					_, err := peer.Execute(ctx, statement, nil)
					require.NoError(t, err)
				}
				before := equalWritesState(t, setup)
				statement, changed := "", false
				for _, label := range order {
					statement += "CALL () { " + strings.Replace(equalWritesRead, "Counted", label, 1) + form.text + " } "
					changed = changed || label == "Counted"
				}
				_, err := writer.Execute(ctx, statement+merge, equalWritesParameters)
				if !changed {
					require.NoError(t, err)
					_, err = writer.Execute(ctx, "COMMIT", nil)
					require.NoError(t, err)
					return
				}
				require.ErrorIs(t, err, storage.ErrConflict)
				_, err = writer.Execute(ctx, "COMMIT", nil)
				require.Error(t, err)
				require.Equal(t, before, equalWritesState(t, setup))
			})
		}
	}
}

// A body that only writes writes values that the clause around it has read: they are
// checked with those of the clauses beside it.
func TestWritingBodiesKeepTheReadsAroundThem(t *testing.T) {
	const merge = "MERGE (k:Doc {id: 'key-b'}) SET k.taken = coalesce(k.taken, 0) + 1"
	for _, body := range []string{
		// The text around the first, third and fourth SET holds "c" also at the place that
		// the value has in the SET: their spaces and the literal matter.
		"CALL (m,c) { SET m.x=c } SET m.flag = 1",
		"CALL (m,c) { SET m.x = c } SET m.flag = 1",
		"FOREACH (i IN ['c'] | SET m.copyxxx = c) SET m.flag = 1",
		"FOREACH (i IN ['c'] | SET m.copyxxx = c) FOREACH (i IN ['c'] | SET m.copyxxx = c) SET m.flag = 1",
		"CALL (m, c) { SET m.copy = c } SET m.flag = 1",
		"CALL (m, c) { WITH m, c AS d SET m.copy = d } SET m.flag = 1",
		"CALL (m, c) { CALL (m, c) { SET m.copy = c } } SET m.flag = 1",
		"CALL (m, c) { MERGE (n:Doc {id: 'm'}) ON MATCH SET n.copy = c } SET m.flag = 1",
		"FOREACH (i IN [1] | SET m.flag = 1   SET m.copy = c) SET m.flag = 1",
		"FOREACH (i IN [1] | FOREACH (j IN [1] | SET m.copy = c)) SET m.flag = 1",
	} {
		for _, changed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/changed %v", body, changed), func(t *testing.T) {
				ctx := t.Context()
				setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id: 'n', x: 0}), (:Doc {id: 'm'}), (:Doc {id: 'key-b', taken: 0})"})
				statements := []string{merge, "CREATE (:Counted)", "COMMIT"}
				if !changed {
					statements[1] = "CREATE (:Other)"
				}
				for _, statement := range statements {
					_, err := peer.Execute(ctx, statement, nil)
					require.NoError(t, err)
				}
				before := equalWritesState(t, setup)
				_, err := writer.Execute(ctx, equalWritesRead+body+" WITH count(*) AS n "+merge, nil)
				if changed {
					require.ErrorIs(t, err, storage.ErrConflict)
					require.Equal(t, before, equalWritesState(t, setup))
					return
				}
				require.NoError(t, err)
				_, err = writer.Execute(ctx, "COMMIT", nil)
				require.NoError(t, err)
			})
		}
	}
}

// A read is claimed where the clause that runs is written, not where the clause around
// it happens to hold the same text at the same distance from its start.
func TestReadsOfABodyHaveTheirOwnPlace(t *testing.T) {
	for query, value := range map[string]string{
		"MATCH (m) WITH m, 1 AS c FOREACH (i IN ['c'] | SET m.copyxxx = c)": "SET m.copyxxx = ",
		"MATCH (m) WITH m, 1 AS c FOREACH (i IN ['c'] | SET m.äß = c)":      "SET m.äß = ",
	} {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
		_, err := exec.Execute(t.Context(), "CREATE (:Doc)", nil)
		require.NoError(t, err)
		nodes, err := exec.storage.GetNodesByLabel(t.Context(), "Doc")
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		clauses, ok := canExecuteAsPipeline(t.Context(), query)
		require.True(t, ok)
		ctx, err := exec.bindPipelineProgram(t.Context(), clauses, nil)
		require.NoError(t, err)
		loop := clauses[len(clauses)-1]
		var starts []int
		owner := &mutationReadUseOwner{program: ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram), receive: func(_ context.Context, use mutationReadUse, _ any) error {
			starts = append(starts, use.start)
			return nil
		}}
		defer owner.close()
		frame, err := owner.invocation(ctx, loop)
		require.NoError(t, err)
		_, err = exec.pipelineApplyForeach(frame, []pipelineRow{{"m": nodes[0], "c": int64(1)}}, loop)
		require.NoError(t, err)
		require.Equal(t, []int{strings.Index(query, value) + len(value)}, starts, query)
	}
}

// PROFILE shows the reads of each of two equal clauses at its own clause.
func TestProfileShowsTheReadsOfEqualSetClauses(t *testing.T) {
	const count = "COUNT { RETURN 1 UNION ALL RETURN 1 }"
	const block = "CALL () { MATCH (m:Doc) SET m.a = " + count + ", m.b = " + count + " } "
	forEachParser(t, func(t *testing.T) {
		exec, ctx := newProfileRuntimeTestExecutor(t, "CREATE (:Doc)")
		one, err := exec.Execute(ctx, "PROFILE "+block+"RETURN 1 AS one", nil)
		require.NoError(t, err)
		two, err := exec.Execute(ctx, "PROFILE "+block+block+"RETURN 1 AS one", nil)
		require.NoError(t, err)
		single, both := profileScalarUnionOperators(executionPlanFromResult(t, one)), profileScalarUnionOperators(executionPlanFromResult(t, two))
		require.NotEmpty(t, single)
		require.Len(t, both, 2*len(single))
		for index, union := range both {
			require.Equal(t, single[index%len(single)].Arguments["executions"], union.Arguments["executions"])
		}
	})
}

// Equal clauses are read once for the statement, whatever the number of their rows.
func TestEqualSetClausesAreReadOnce(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	_, err := exec.Execute(t.Context(), "CREATE (:Doc {id: 'm'}), (:Counted)", nil)
	require.NoError(t, err)
	for _, set := range []string{"SET m.copy = c, m += {flag: c}", "MERGE (n:Doc {id: 'm'}) ON MATCH SET n.copy = c ON MATCH SET n.flag = c", "REMOVE m['k' + toString(c)]"} {
		block := "CALL (i) { " + equalWritesRead + set + " } "
		requireEachTextAnalysedOnce(t, exec, "UNWIND range(1, 50) AS i "+block+block+"RETURN count(i) AS n")
	}
}

// Clients that run one statement at once each have readings and places of their own.
func TestEqualSetClausesByManyClients(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	setup := NewStorageExecutor(store)
	_, err := setup.Execute(t.Context(), "CREATE (:Counted), (:Counted) WITH 1 AS one UNWIND range(0, 7) AS i CREATE (:Doc {id: 'd' + toString(i)})", nil)
	require.NoError(t, err)
	const block = "CALL () { MATCH (s:Counted) WITH count(s) AS c MATCH (m:Doc {id: $id}) SET m.copy = coalesce(m.copy, 0) + c } "
	var clients sync.WaitGroup
	failures := make([]error, 8)
	for client := range failures {
		clients.Go(func() {
			exec := NewStorageExecutor(store)
			for range 20 {
				if _, err := exec.Execute(t.Context(), block+block+"RETURN 1 AS one", map[string]interface{}{"id": fmt.Sprintf("d%d", client)}); err != nil {
					failures[client] = err
					return
				}
			}
		})
	}
	clients.Wait()
	for _, err := range failures {
		require.NoError(t, err)
	}
	result, err := setup.Execute(t.Context(), "MATCH (m:Doc) RETURN collect(DISTINCT m.copy) AS copies", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{[]interface{}{int64(80)}}}, result.Rows)
}
