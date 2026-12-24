package cypher

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// oldValueForms are statements that write on the strength of a value of n (or
// of the relationship r beside it), each with the condition or the value in
// another place. Whatever the form, the write depends on what it read: when a
// peer has changed that since BEGIN, the commit is refused, and when a peer
// has changed anything else on the same entities, it is accepted (N152-1039 /
// N152-1076).
var oldValueForms = []struct{ name, write string }{
	{"subquery in a CREATE map", "CREATE (:OvC {copy: COUNT { MATCH (k:OvN {id:'n'}) WHERE k.x = 0 }})"},
	{"pattern map, CREATE", "MATCH (n:OvN {id:'n', x:0}) CREATE (:OvC {copy:0})"},
	{"pattern map, MERGE", "MATCH (n:OvN {id:'n', x:0}) MERGE (c:OvC {id:'n'}) SET c.copy = 0"},
	{"pattern map, relationship from the node", "MATCH (n:OvN {id:'n', x:0}) CREATE (n)-[:BOOKED]->(:OvC {copy:0})"},
	{"pattern map, anonymous node", "MATCH (:OvN {id:'n', x:0}) CREATE (:OvC {copy:0})"},
	{"pattern map, anonymous node in a product", "MATCH (:OvN {id:'n', x:0}), (m:OvM {id:'n'}) SET m.copy = 0"},
	{"pattern map, comments and line breaks", "MATCH (:OvN {id:'n', // the node\n x:0}),\n\t(m:OvM {id:'n'})\n/* then */  SET   m.copy = 0"},
	{"pattern map in a CALL", "CALL { MATCH (:OvN {id:'n', x:0}) CREATE (:OvC {copy:0}) }"},
	{"pattern map, relationship", "MATCH ()-[r:HAS {x:0}]->() CREATE (:OvC {copy:0})"},
	{"label", "MATCH (n:Free {id:'n'}) CREATE (:OvC {copy:0})"},
	{"label of an anonymous node", "MATCH (:Free {id:'n'}) CREATE (:OvC {copy:0})"},
	{"UNWIND list", "MATCH (n:OvN {id:'n'}) UNWIND CASE WHEN n.x = 0 THEN [1] ELSE [] END AS i CREATE (:OvC {copy:0})"},
	{"EXISTS in WHERE", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (k:OvN {id:'n'}) WHERE k.x = 0 } CREATE (:OvC {copy:0})"},
	{"EXISTS of an anonymous node", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (:OvN {id:'n', x:0}) } CREATE (:OvC {copy:0})"},
	{"COUNT of an anonymous node with a condition", "MATCH (m:OvM {id:'n'}) WHERE COUNT { (:OvN {id:'n', x:0}) } = 1 SET m.copy = 0"},
	{"EXISTS over a relationship, value of its end", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (m)-[:OF]->(k:OvN) WHERE k.x = 0 } CREATE (:OvC {copy:0})"},
	{"EXISTS that finds the row's own node", "MATCH (n:OvN {id:'n'}) WHERE EXISTS { MATCH (k:OvN {id:'n'}) WHERE k.x = 0 } CREATE (:OvC {copy:0})"},
	{"condition in the pattern beside a WHERE", "MATCH (n:OvN WHERE n.x = 0) WHERE n.id = 'n' SET n.y = 0"},
	{"condition in a list predicate beside a WHERE", "MATCH (n:OvN {id:'n'}) WITH n, any(i IN [0] WHERE i = n.x) AS free WHERE free AND n.id = 'n' SET n.y = 0"},
	{"condition on a variable a WITH dropped", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = m.present - 1 WITH n SET n.y = 0"},
	{"condition on a variable the statement has written", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = m.present - 1 SET m.present = 9 WITH n, m SET n.y = 0"},
	{"end node in a list", "MATCH (:OvM {id:'n'})-[r:OF]->() WITH [endNode(r)] AS ns CREATE (:OvC {copy:ns[0].x})"},
	{"end node in a map", "MATCH (:OvM {id:'n'})-[r:OF]->() WITH {n:endNode(r)} AS e CREATE (:OvC {copy:e.n.x})"},
	{"end node collected", "MATCH (:OvM {id:'n'})-[r:OF]->() WITH collect(endNode(r)) AS ns CREATE (:OvC {copy:ns[0].x})"},
	{"end node read in place", "MATCH (:OvM {id:'n'})-[r:OF]->() CREATE (:OvC {copy:endNode(r).x})"},
	{"end node returned by a CALL", "MATCH (:OvM {id:'n'})-[r:OF]->() CALL (r) { RETURN endNode(r) AS e } CREATE (:OvC {copy:e.x})"},
	{"pattern comprehension over a relationship", "MATCH (m:OvM {id:'n'}) WITH [(m)-[:OF]->(k) | k.x] AS xs CREATE (:OvC {copy:xs[0]})"},
	{"node of a pattern comprehension over a relationship", "MATCH (m:OvM {id:'n'}) WITH [(m)-[:OF]->(k) | k] AS ks CREATE (:OvC {copy:ks[0].x})"},
	{"value kept before a nested CALL locks its node", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v CALL (n) { CALL (n) { SET n.turn = 1 } } SET n.y = v + 1"},
	{"value kept before a nested FOREACH locks its node", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v FOREACH (i IN [1] | FOREACH (j IN [1] | SET n.turn = 1)) SET n.y = v + 1"},
	{"map projection", "MATCH (n:OvN {id:'n'}) WITH n {.x} AS p CREATE (:OvC {copy:p.x})"},
	{"reduce", "MATCH (n:OvN {id:'n'}) WITH reduce(v = 0, k IN [n] | v + k.x) AS v CREATE (:OvC {copy:v})"},
	{"key of a REMOVE", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) REMOVE m[CASE n.x WHEN 0 THEN 'present' ELSE 'none' END]"},
	{"label of a SET", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) SET m:$(toString(n.x)), m.copy = 0"},
	{"EXISTS as a value", "MATCH (m:OvM {id:'n'}) WITH EXISTS { MATCH (k:OvN {id:'n', x:0}) } AS free WHERE free CREATE (:OvC {copy:0})"},
	{"COUNT", "MATCH (m:OvM {id:'n'}) WHERE COUNT { MATCH (k:OvN {id:'n'}) WHERE k.x = 0 } > 0 SET m.copy = 0"},
	{"COLLECT", "MATCH (m:OvM {id:'n'}) SET m.copy = COLLECT { MATCH (k:OvN {id:'n'}) RETURN k.x }[0]"},
	{"COLLECT of the node", "MATCH (m:OvM {id:'n'}) WITH m, COLLECT { MATCH (k:OvN {id:'n'}) RETURN k } AS ks SET m.copy = ks[0].x"},
	{"CALL with a condition", "MATCH (n:OvN {id:'n'}) CALL (n) { WITH n WHERE n.x = 0 RETURN 1 AS ok } CREATE (:OvC {copy:0})"},
	{"CALL returning the value", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) CALL (n) { RETURN n.x AS v } SET m.copy = v"},
	{"CALL that reads by itself", "MATCH (m:OvM {id:'n'}) CALL { MATCH (k:OvN {id:'n'}) RETURN k.x AS v } SET m.copy = v"},
	{"CALL with an aggregation", "MATCH (m:OvM {id:'n'}) CALL { MATCH (k:OvN) RETURN sum(k.x) AS v } SET m.copy = v"},
	{"CALL with a UNION", "MATCH (m:OvM {id:'n'}) CALL { MATCH (k:OvN {id:'n'}) RETURN k.x AS v UNION MATCH (k:OvN {id:'n'}) RETURN k.x AS v } SET m.copy = v"},
	{"node of a path", "MATCH p = (n:OvN {id:'n'}) WITH nodes(p)[0].x AS v CREATE (:OvC {copy:v})"},
	{"relationship of a path", "MATCH p = ()-[:HAS]->() WITH relationships(p)[0].x AS v CREATE (:OvC {copy:v})"},
	{"relationships of variable length", "MATCH (:OvM {id:'n'})-[rs:HAS*1..2]->() WITH [r IN rs | r.x][0] AS v CREATE (:OvC {copy:v})"},
	{"OPTIONAL MATCH", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (n:OvN {id:'n', x:0}) WITH m, n WHERE n IS NOT NULL SET m.copy = 0"},
	{"REMOVE", "MATCH (n:OvN {id:'n', x:0}), (m:OvM {id:'n'}) REMOVE m.present"},
	{"DELETE of a relationship", "MATCH (n:OvN {id:'n', x:0}), (:OvM {id:'n'})-[r:HAS]->() DELETE r"},
	{"count without a variable", "MATCH (:OvN {x:0}) WITH count(*) AS free CREATE (:OvC {copy:free})"},
	{"text key", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) SET m.copy = n['x']"},
	{"FOREACH list", "MATCH (n:OvN {id:'n'}) FOREACH (i IN CASE WHEN n.x = 0 THEN [1] ELSE [] END | CREATE (:OvC {copy:0}))"},
	{"condition on another node than the target", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = 0 SET m.copy = 0"},
	{"value kept before its node is locked", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v SET n.turn = 1 CREATE (:OvC {copy:v})"},
	{"value kept before its node is locked, two SET", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v SET n.turn = 1 WITH n, v SET n.y = v"},
	{"value kept before a MERGE action", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WITH n, m, n.x AS v MERGE (m)-[:OF]->(n) ON MATCH SET n.y = v"},
	{"value that groups", "MATCH (n:OvN {id:'n'}) WITH n.x AS v WITH v, count(*) AS c CREATE (:OvC {copy:c})"},
	{"value that chooses the target", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WITH CASE WHEN n.x = 0 THEN m END AS c SET c.copy = 0"},
	{"value of a MERGE action", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) MERGE (m)-[r:OF]->(n) ON MATCH SET r.copy = n.x"},
	{"alias read before the target is written", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v SET n.y = v"},
	{"value kept before a CALL locks its node", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v CALL (n) { SET n.turn = 1 } SET n.y = v + 1"},
	{"value kept before a FOREACH locks its node", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v FOREACH (i IN [1] | SET n.turn = i) SET n.y = v + 1"},
	{"value kept before a FOREACH writes twice", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS v FOREACH (i IN [1] | SET n.turn = i SET n.y = v + 1)"},
	{"other copy of a node a CALL locks", "MATCH (n:OvN {id:'n'}), (k:OvN {id:'n'}) CALL (n) { SET n.turn = 1 RETURN 1 AS one } CREATE (:OvC {copy:k.x})"},
	{"read after a write in a CALL", "CALL { MATCH (n:OvN {id:'n'}) CREATE (:OvK {id:'made'}) RETURN n.x AS v } CREATE (:OvC {copy:v})"},
	{"path read after its node is locked", "MATCH p = (:OvM {id:'n'})-[:OF]->(n:OvN) SET n.turn = 1 CREATE (:OvC {copy:nodes(p)[1].x})"},
	{"node bound twice, one of them locked", "MATCH (n:OvN {id:'n'}), (k:OvN {id:'n'}) SET n.turn = 1 CREATE (:OvC {copy:k.x})"},
	{"old image kept in a list", "MATCH (n:OvN {id:'n'}) WITH [n] AS ns MATCH (n:OvN {id:'n'}) SET n.turn = 1 CREATE (:OvC {copy:ns[0].x})"},
	{"old image kept in a list, read by the write", "MATCH (n:OvN {id:'n'}) WITH [n] AS ns MATCH (n:OvN {id:'n'}) SET n.y = ns[0].x"},
	{"start node of a relationship", "MATCH ()<-[r:OF]-() WITH endNode(r) AS n CREATE (:OvC {copy:n.x})"},
	{"EXISTS after another write", "MATCH (m:OvM {id:'n'}) SET m.turn = 1 WITH m WHERE EXISTS { MATCH (k:OvN {id:'n'}) WHERE k.x = 0 } SET m.copy = 0"},
	{"MERGE of a relationship after a write", "MATCH (n:OvN {id:'n', x:0}), (m:OvM {id:'n'}) SET m.copy = 0 MERGE (m)-[:OF]->(n)"},
}

func newOldValueStore(t *testing.T) (storage.Engine, *StorageExecutor) {
	t.Helper()
	store, setup := newMergeRaceStore(t)
	for _, statement := range []string{
		"CREATE CONSTRAINT FOR (n:OvN) REQUIRE n.id IS UNIQUE",
		"CREATE (n:OvN:Free {id:'n', x:0}), (m:OvM {id:'n', copy:-1, present:1})-[:HAS {x:0}]->(:OvK {id:'n'}), (m)-[:OF]->(n)",
	} {
		_, err := setup.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return store, setup
}

func TestWriteOnAnOldValueIsRefusedInEveryForm(t *testing.T) {
	const state = "OPTIONAL MATCH (c:OvC) WITH count(c) AS created MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[r:HAS]->() RETURN created, n.x, n.y, m.copy, m.present, r.x"
	const change = "MATCH (n:OvN {id:'n'}) SET n.x = 1 REMOVE n:Free WITH n MATCH (:OvM {id:'n'})-[r:HAS]->() SET r.x = 1"
	for _, form := range oldValueForms {
		t.Run(form.name, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), change, nil)
			require.NoError(t, err)

			want := [][]any{{int64(0), int64(1), nil, int64(-1), int64(1), int64(1)}}
			_, err = writer.Execute(t.Context(), form.write, nil)
			if err == nil {
				_, err = writer.Execute(t.Context(), "COMMIT", nil)
			}
			if err != nil {
				require.ErrorIs(t, err, storage.ErrConflict)
				_, _ = writer.Execute(t.Context(), "ROLLBACK", nil)
			} else {
				// An accepted write is the one a new transaction would make. A
				// decision about a relationship reads the committed one, and a
				// condition on the node that is written is checked again on it.
				fresh, freshSetup := newOldValueStore(t)
				_, err = freshSetup.Execute(t.Context(), change, nil)
				require.NoError(t, err)
				_, err = NewStorageExecutor(fresh).Execute(t.Context(), form.write, nil)
				require.NoError(t, err)
				right, err := freshSetup.Execute(t.Context(), state, nil)
				require.NoError(t, err)
				want = right.Rows
			}
			kept, err := setup.Execute(t.Context(), state, nil)
			require.NoError(t, err)
			require.Equal(t, want, kept.Rows, "no write from the old value, and the peer's change stays")
		})
	}
}

// The peer's change can also come after the statement. The commit is refused
// then, unless the statement has locked what the peer changes: the peer waits.
func TestWriteOnAValueChangedBeforeTheCommitIsRefusedInEveryForm(t *testing.T) {
	const change = "MATCH (n:OvN {id:'n'}) SET n.x = 1 REMOVE n:Free WITH n MATCH (:OvM {id:'n'})-[r:HAS]->() SET r.x = 1"
	for _, form := range oldValueForms {
		t.Run(form.name, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), form.write, nil)
			require.NoError(t, err)
			waiting, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			if _, err = setup.Execute(waiting, change, nil); err != nil {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				_, err = writer.Execute(t.Context(), "COMMIT", nil)
				require.NoError(t, err)
				return
			}
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.ErrorIs(t, err, storage.ErrConflict)
		})
	}
}

func TestWriteBesideAnUnrelatedChangeIsAcceptedInEveryForm(t *testing.T) {
	for _, form := range oldValueForms {
		t.Run(form.name, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), "MATCH (a:OvM {id:'n'})-[r]->(b) SET a.seen = 1, a:Seen, r.seen = 1, b.seen = 1, b:Seen", nil)
			require.NoError(t, err)

			_, err = writer.Execute(t.Context(), form.write, nil)
			require.NoError(t, err)
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err, "nothing the statement names has changed")

			seen, err := setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) RETURN n.seen, m.seen", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1), int64(1)}}, seen.Rows, "the peer's change stays")
		})
	}
}

// A leading UNWIND over a list of rows is run by operators of its own, some on
// a rewritten text. What they match is recorded like any other row's.
func TestUnwoundRowsDependOnWhatTheyMatched(t *testing.T) {
	createBatch := func(trace HotPathTrace) bool { return trace.UnwindMultiMatchCreateBatch }
	mergeBatch := func(trace HotPathTrace) bool { return trace.UnwindMergeChainBatch }
	anyRoute := func(HotPathTrace) bool { return true }
	params := map[string]any{"ids": []any{"n"}, "rows": []any{map[string]any{"id": "n", "x": int64(0)}}}
	for _, tc := range []struct {
		name, write string
		route       func(HotPathTrace) bool
	}{
		{"nodes matched by key", "UNWIND $rows AS row MATCH (n:Free {id:row.id}) MATCH (m:OvM {id:row.id}) CREATE (n)-[:BOOKED]->(m)", createBatch},
		{"MERGE under a condition", "UNWIND $rows AS row MATCH (n:OvN {id:row.id}) WHERE n.x = 0 MERGE (c:OvC {id:row.id}) SET c.copy = row.x", mergeBatch},
		{"MERGE of a read value", "UNWIND $rows AS row MATCH (n:OvN {id:row.id}) MERGE (c:OvC {id:row.id}) SET c.copy = n.x", anyRoute},
		{"key compared in WHERE", "UNWIND $ids AS id MATCH (n:OvN) WHERE n.id = id AND n.x = 0 CREATE (:OvC {copy:0}) RETURN count(*) AS made", anyRoute},
		{"anonymous node matched by key", "UNWIND $rows AS row MATCH (:OvN {id:row.id, x:row.x}) MATCH (m:OvM {id:row.id}) CREATE (m)-[:BOOKED]->(m)", anyRoute},
		{"value of the row in the pattern", "UNWIND $rows AS row MATCH (n:OvN {id:row.id, x:row.x}) CREATE (:OvC {copy:0})", anyRoute},
	} {
		for _, peer := range []struct {
			name, change string
			conflict     bool
		}{
			{"named change", "MATCH (n:OvN {id:'n'}) SET n.x = 1 REMOVE n:Free", true},
			{"other change", "MATCH (n:OvN {id:'n'}) SET n.seen = 1, n:Seen", false},
		} {
			t.Run(tc.name+", "+peer.name, func(t *testing.T) {
				store, setup := newOldValueStore(t)
				for _, index := range []string{"CREATE INDEX FOR (n:Free) ON (n.id)", "CREATE INDEX FOR (m:OvM) ON (m.id)"} {
					_, err := setup.Execute(t.Context(), index, nil)
					require.NoError(t, err)
				}
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
				require.NoError(t, err)
				_, err = setup.Execute(t.Context(), peer.change, nil)
				require.NoError(t, err)
				written, err := writer.Execute(t.Context(), tc.write, params)
				require.NoError(t, err)
				require.True(t, tc.route(writer.LastHotPathTrace()), "another operator ran the rows")
				require.Equal(t, 1, written.Stats.NodesCreated+written.Stats.RelationshipsCreated)
				_, err = writer.Execute(t.Context(), "COMMIT", nil)
				if peer.conflict {
					require.ErrorIs(t, err, storage.ErrConflict)
					return
				}
				require.NoError(t, err)
			})
		}
	}
}

// A property of the statement's own rows is no read of a node that has one of
// the same name, whichever operator runs the batch.
func TestBatchRowsDoNotNameTheNodesProperties(t *testing.T) {
	params := map[string]any{"rows": []any{map[string]any{"id": "n", "x": int64(7)}}}
	for _, write := range []string{
		"UNWIND $rows AS row MATCH (n:OvN {id:row.id}) MATCH (m:OvM {id:row.id}) CREATE (m)-[:BOOKED {x:row.x}]->(n)",
		"UNWIND $rows AS row MATCH (n:OvN {id:row.id}) MATCH (m:OvM {id:row.id}) MERGE (m)-[r:BOOKED {x:row.x}]->(n) SET r += row",
		"UNWIND $rows AS row MATCH (n:OvN {id:row.id}) MERGE (c:OvC {id:row.id}) SET c.copy = row.x RETURN n.x",
		"UNWIND $rows AS row MATCH (n:OvN {id:row.id}) CREATE (:OvC {copy:row.x}) RETURN count(*) AS made",
		"UNWIND $rows AS row MATCH (n:OvN {id:row.id}) SET n.turn = row.x",
	} {
		t.Run(write, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) SET n.x = 1, m.x = 1", nil)
			require.NoError(t, err)
			_, err = writer.Execute(t.Context(), write, params)
			require.NoError(t, err)
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err)
		})
	}
}

// Where a statement uses the whole node, any change of it counts.
func TestWriteFromAWholeNodeIsRefusedForAnyChange(t *testing.T) {
	for _, write := range []string{
		"MATCH (n:OvN {id:'n'}) CREATE (c:OvC) SET c = n",
		"MATCH (n:OvN {id:'n'}) CREATE (c:OvC) SET c += properties(n)",
		"MATCH (n:OvN {id:'n'}) WITH properties(n) AS p CREATE (:OvC {copy:p.x})",
		"MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) SET m.copy = n[$key]",
		"MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) SET m.copy = size(keys(n))",
	} {
		t.Run(write, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) SET n.seen = 1", nil)
			require.NoError(t, err)
			_, err = writer.Execute(t.Context(), write, map[string]any{"key": "x"})
			if err == nil {
				_, err = writer.Execute(t.Context(), "COMMIT", nil)
			}
			require.ErrorIs(t, err, storage.ErrConflict)
		})
	}
}

// A peer that deletes what a write depends on refuses it, whichever property
// the statement names.
func TestWriteOnADeletedNodeOrRelationshipIsRefused(t *testing.T) {
	for _, tc := range []struct{ name, remove, write string }{
		{"node", "MATCH (n:OvN {id:'n'}) DETACH DELETE n", "MATCH (n:OvN {id:'n', x:0}) CREATE (:OvC {copy:0})"},
		{"relationship", "MATCH ()-[r:HAS]->() DELETE r", "MATCH ()-[r:HAS {x:0}]->() CREATE (:OvC {copy:0})"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), tc.remove, nil)
			require.NoError(t, err)
			requireStaleSourceWriteRejected(t, t.Context(), setup, writer, tc.write, "MATCH (c:OvC) RETURN count(c)")
		})
	}
}

// Two transfers that meet on one account both apply: the second waits for the
// account's write lock and adds to what the first left there. Its condition
// read the other account only.
func TestConditionOnOneTargetDoesNotRefuseAnother(t *testing.T) {
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(t.Context(), "CREATE (:Acc {id:'a', v:10}), (:Acc {id:'b', v:0})", nil)
	require.NoError(t, err)
	writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
	_, err = writer.Execute(t.Context(), "MATCH (a:Acc {id:'a'}) RETURN a.v", nil)
	require.NoError(t, err)
	_, err = setup.Execute(t.Context(), "MATCH (b:Acc {id:'b'}) SET b.v = b.v + 5", nil)
	require.NoError(t, err)

	_, err = writer.Execute(t.Context(), "MATCH (a:Acc {id:'a'}), (b:Acc {id:'b'}) WHERE a.v >= 3 SET a.v = a.v - 3, b.v = b.v + 3", nil)
	require.NoError(t, err)
	_, err = writer.Execute(t.Context(), "COMMIT", nil)
	require.NoError(t, err)
	got, err := setup.Execute(t.Context(), "MATCH (a:Acc {id:'a'}), (b:Acc {id:'b'}) RETURN a.v, b.v", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(7), int64(8)}}, got.Rows)
}

// A statement that names a changed value but does not write on the strength of
// the old one is accepted: it reads the value under the write lock, or after
// its last write.
func TestWriteWithoutAnOldValueIsAccepted(t *testing.T) {
	const node, both = "MATCH (n:OvN {id:'n'}) ", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) "
	for _, tc := range []struct {
		name, write string
		x, copy     any
	}{
		{"counter and its record", node + "SET n.x = n.x + 1 CREATE (:OvC {copy:n.x})", int64(2), int64(2)},
		{"counter and its record through WITH", node + "SET n.x = n.x + 1 WITH n, n.x AS v CREATE (:OvC {copy:v})", int64(2), int64(2)},
		{"counter reached by a path", "MATCH p = (m:OvM {id:'n'})-[:OF]->(n:OvN) SET n.x = n.x + 1 CREATE (:OvC {copy:n.x})", int64(2), int64(2)},
		{"counter in a CALL", "CALL { MATCH (n:OvN {id:'n'}) SET n.x = n.x + 1 RETURN n.x AS v } CREATE (:OvC {copy:v})", int64(2), int64(2)},
		{"counter of the outer node in a CALL", node + "CALL (n) { SET n.x = n.x + 1 RETURN n.x AS v } CREATE (:OvC {copy:v})", int64(2), int64(2)},
		{"two writes in a row", node + "SET n.x = n.x + 1 WITH n SET n.y = n.x CREATE (:OvC {copy:n.y})", int64(2), int64(2)},
		{"counters of a batch", "UNWIND [{id:'n'}] AS row MATCH (n:OvN {id:row.id}) SET n.x = n.x + 1", int64(2), nil},
		{"counters of a batch, MERGE", "UNWIND [{id:'n'}] AS row MERGE (n:OvN {id:row.id}) SET n.x = n.x + 1", int64(2), nil},
		{"counter raised twice", "UNWIND [1,2] AS i MATCH (n:OvN {id:'n'}) SET n.x = n.x + i", int64(4), nil},
		{"counter in a list", node + "WITH collect(n) AS ns FOREACH (k IN ns | SET k.x = k.x + 1)", int64(2), nil},
		{"counter behind an EXISTS", node + "WHERE EXISTS { MATCH (m:OvM {id:'n'}) WHERE m.copy = -1 } SET n.x = n.x + 1", int64(2), nil},
		{"counter raised by a COUNT", node + "SET n.x = n.x + COUNT { MATCH (m:OvM {id:'n'}) }", int64(2), nil},
		{"counter returned", node + "SET n.x = n.x + 1 RETURN n {.*}, n.x", int64(2), nil},
		{"other node's value returned after the write", both + "SET m.copy = 0 RETURN n.x", int64(1), nil},
		{"read after the write, through a list", "MATCH (:OvN {id:'n'}), (m:OvM {id:'n'}) CREATE (:OvC {copy:0}) RETURN [m][0].x", int64(1), int64(0)},
		{"counted before, read after the write", "WITH COUNT { MATCH (n:OvN) } AS c MATCH (m:OvM {id:'n'}) CREATE (:OvC {copy:c}) RETURN [m][0].x", int64(1), int64(1)},
		{"relationship to the node", both + "CREATE (m)-[:BOOKED]->(n)", int64(1), nil},
		{"MERGE action on its own target", both + "MERGE (m)-[:OF]->(n) ON MATCH SET n.x = n.x + 1", int64(2), nil},
		{"MERGE action and its record", both + "MERGE (m)-[:OF]->(n) ON MATCH SET n.x = n.x + 1 CREATE (:OvC {copy:n.x})", int64(2), int64(2)},
		{"MERGE of the node and its record", "MERGE (n:OvN {id:'n'}) ON MATCH SET n.x = n.x + 1 CREATE (:OvC {copy:n.x})", int64(2), int64(2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) RETURN n.x", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) SET n.x = 1", nil)
			require.NoError(t, err)
			for _, statement := range []string{tc.write, "COMMIT"} {
				_, err = writer.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
			}
			got, err := setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) OPTIONAL MATCH (c:OvC) RETURN n.x, c.copy", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{tc.x, tc.copy}}, got.Rows)
		})
	}
}

// A statement reads a node its transaction already holds for writing as last
// committed, so what it decides from that node is no old value.
func TestNodeLockedByAnEarlierStatementIsNoOldValue(t *testing.T) {
	store, setup := newOldValueStore(t)
	writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
	_, err := writer.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) RETURN n.x", nil)
	require.NoError(t, err)
	_, err = setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) SET n.x = 1", nil)
	require.NoError(t, err)
	for _, statement := range []string{
		"MATCH (n:OvN {id:'n'}) SET n.turn = 1",
		"MATCH (n:OvN {id:'n', x:1}) CREATE (:OvC {copy:n.x})",
		"MATCH (n:OvN {id:'n'}) WITH n, n.x AS v SET n.x = v + 1",
		"COMMIT",
	} {
		_, err = writer.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	got, err := setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}), (c:OvC) RETURN n.x, c.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2), int64(1)}}, got.Rows)
}

// Each row depends on what that row received: a change of a node that another
// row of the same statement was about does not refuse the write.
func TestRowsDependOnTheirOwnNodesOnly(t *testing.T) {
	for _, tc := range []struct {
		name, write string
		// looked: what the body of a subquery looked at counts for every row it is
		// evaluated for, also the candidates it turned away.
		looked bool
	}{
		{"MATCH and WITH", "MATCH (k:T) WITH k WHERE k.id = 'a' CREATE (:C {copy:k.x})", false},
		{"label and key", "MATCH (k:T) WHERE k.id = 'a' CREATE (:C {copy:k.x})", false},
		{"CALL", "CALL { MATCH (k:T) RETURN k.id AS id, k.x AS x } WITH id, x WHERE id = 'a' CREATE (:C {copy:x})", true},
		{"CALL of the node", "CALL { MATCH (k:T) RETURN k } WITH k WHERE k.id = 'a' CREATE (:C {copy:k.x})", true},
		{"group of an aggregation", "MATCH (k:T) WITH k.id AS id, sum(k.x) AS x WITH id, x WHERE id = 'a' CREATE (:C {copy:x})", false},
		{"EXISTS as a value", "MATCH (k:T) WITH k, EXISTS { MATCH (w:T) WHERE w.id = k.id AND w.x = 0 } AS ok WITH k, ok WHERE k.id = 'a' AND ok CREATE (:C {copy:0})", true},
		{"EXISTS in the WHERE of a MATCH", "MATCH (k:T) WHERE EXISTS { MATCH (w:T) WHERE w.id = k.id AND w.x = 0 } AND k.id = 'a' CREATE (:C {copy:0})", true},
		{"COLLECT", "MATCH (k:T) WITH k, COLLECT { MATCH (w:T) WHERE w.id = k.id RETURN w.x } AS xs WHERE k.id = 'a' CREATE (:C {copy:xs[0]})", true},
		{"EXISTS stops at its witness", "MATCH (k:T {id:'a'}) WHERE EXISTS { MATCH (w:T {id:'a'}) WHERE w.x = 0 } CREATE (:C {copy:0})", false},
	} {
		for _, changed := range []string{"a", "b"} {
			if changed == "b" && tc.looked {
				continue
			}
			t.Run(tc.name+", "+changed+" changed", func(t *testing.T) {
				store, setup := newMergeRaceStore(t)
				_, err := setup.Execute(t.Context(), "CREATE (:T {id:'a', x:0}), (:T {id:'b', x:0})", nil)
				require.NoError(t, err)
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				_, err = writer.Execute(t.Context(), "MATCH (k:T) RETURN count(k)", nil)
				require.NoError(t, err)
				_, err = setup.Execute(t.Context(), "MATCH (k:T {id:$id}) SET k.x = 1", map[string]any{"id": changed})
				require.NoError(t, err)
				_, err = writer.Execute(t.Context(), tc.write, nil)
				if err == nil {
					_, err = writer.Execute(t.Context(), "COMMIT", nil)
				}
				if changed == "a" {
					require.ErrorIs(t, err, storage.ErrConflict)
					return
				}
				require.NoError(t, err)
			})
		}
	}
}

// Clients that each raise a counter of their own and read one node are never
// refused because another client keeps changing another property of that node,
// and no change is lost.
func TestCountersBesideAChangingNodeAreExactAndNotRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const clients, rounds = 4, 15
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Conf {id:1, v:7, seen:0}) WITH 1 AS one UNWIND range(1,4) AS id CREATE (:Acc {id:id, c:0})", nil)
	require.NoError(t, err)

	stop := make(chan struct{})
	peer := make(chan error, 1)
	go func() {
		exec := NewStorageExecutor(store)
		for {
			select {
			case <-stop:
				peer <- nil
				return
			default:
			}
			if _, err := exec.Execute(ctx, "MATCH (k:Conf {id:1}) SET k.seen = k.seen + 1", nil); err != nil {
				peer <- err
				return
			}
		}
	}()
	forms := []string{
		"MATCH (k:Conf {id:1, v:7}) MATCH (n:Acc {id:$id}) SET n.c = n.c + 1 CREATE (:Step {v:k.v})",
		"MATCH (k:Conf {id:1}) WHERE k.v = 7 MATCH (n:Acc {id:$id}) SET n.c = n.c + 1",
		"MATCH (n:Acc {id:$id}) WHERE EXISTS { MATCH (k:Conf {id:1}) WHERE k.v = 7 } SET n.c = n.c + 1",
	}
	failures := make(chan error, clients)
	var workers sync.WaitGroup
	for client := 1; client <= clients; client++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			exec := NewStorageExecutor(store)
			for round := 0; round < rounds; round++ {
				for _, statement := range []string{"BEGIN", forms[round%len(forms)], "COMMIT"} {
					if _, err := exec.Execute(ctx, statement, map[string]any{"id": int64(client)}); err != nil {
						failures <- fmt.Errorf("client %d, round %d, %s: %w", client, round, statement, err)
						return
					}
				}
			}
		}()
	}
	workers.Wait()
	close(stop)
	require.NoError(t, <-peer)
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	got, err := setup.Execute(ctx, "MATCH (n:Acc) RETURN collect(DISTINCT n.c), count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{[]any{int64(rounds)}, int64(clients)}}, got.Rows)
}
