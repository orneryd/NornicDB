package cypher

import (
	"context"
	"fmt"
	"strings"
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
	{"pattern map, anonymous relationship", "MATCH (:OvM {id:'n'})-[:HAS {x:0}]->() CREATE (:OvC {copy:0})"},
	{"label", "MATCH (n:Free {id:'n'}) CREATE (:OvC {copy:0})"},
	{"label of an anonymous node", "MATCH (:Free {id:'n'}) CREATE (:OvC {copy:0})"},
	{"UNWIND list", "MATCH (n:OvN {id:'n'}) UNWIND CASE WHEN n.x = 0 THEN [1] ELSE [] END AS i CREATE (:OvC {copy:0})"},
	{"EXISTS in WHERE", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (k:OvN {id:'n'}) WHERE k.x = 0 } CREATE (:OvC {copy:0})"},
	{"EXISTS of an anonymous node", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (:OvN {id:'n', x:0}) } CREATE (:OvC {copy:0})"},
	{"COUNT of an anonymous node with a condition", "MATCH (m:OvM {id:'n'}) WHERE COUNT { (:OvN {id:'n', x:0}) } = 1 SET m.copy = 0"},
	{"EXISTS over a relationship", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { (m)-[:HAS {x:0}]->() } CREATE (:OvC {copy:0})"},
	{"EXISTS over a relationship, value of its end", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (m)-[:OF]->(k:OvN) WHERE k.x = 0 } CREATE (:OvC {copy:0})"},
	{"EXISTS that finds the row's own node", "MATCH (n:OvN {id:'n'}) WHERE EXISTS { MATCH (k:OvN {id:'n'}) WHERE k.x = 0 } CREATE (:OvC {copy:0})"},
	{"condition in the pattern beside a WHERE", "MATCH (n:OvN WHERE n.x = 0) WHERE n.id = 'n' SET n.y = 0"},
	{"condition in a list predicate beside a WHERE", "MATCH (n:OvN {id:'n'}) WITH n, any(i IN [0] WHERE i = n.x) AS free WHERE free AND n.id = 'n' SET n.y = 0"},
	{"condition on a variable a WITH dropped", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = m.present - 1 WITH n SET n.y = 0"},
	{"condition on a variable the statement has written", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = m.present - 1 SET m.present = 9 WITH n, m SET n.y = 0"},
	{"value read after a lock that a CALL took under another name", "MATCH (n:OvN {id:'n'}) WITH n, [n] AS held CALL (held) { UNWIND held AS one SET one += {} RETURN count(one) AS c } CREATE (:OvC {copy:n.x})"},
	{"whole node after a lock that a CALL took under another name", "MATCH (n:OvN {id:'n'}) WITH n, [n] AS held CALL (held) { UNWIND held AS one SET one += {} RETURN count(one) AS c } WITH properties(n) AS p CREATE (:OvC {copy:p.x})"},
	{"value of another copy than the one that was locked", "MATCH (n:OvN {id:'n'}) MATCH (k:OvN {id:'n'}) SET k += {} CREATE (:OvC {copy:n.x})"},
	{"value of a list that an earlier row reads before its node is locked", "MATCH (n:OvN {id:'n'}) MATCH (t:OvT {id:'t'}) WITH [n] AS ns, [t, n] AS both UNWIND both AS one SET one.copy = ns[0].x"},
	{"value of a list that an earlier row reads after another lock", "MATCH (n:OvN {id:'n'}) MATCH (t:OvT {id:'t'}) WITH [n] AS ns, [t, n] AS both UNWIND both AS one CALL (one, ns) { SET one.y = 1 WITH ns CREATE (:OvC {copy:ns[0].x}) }"},
	{"condition in the DELETE of its relationship and a node", "MATCH (:OvM {id:'n'})-[r:HAS]->(), (t:OvT {id:'t'}) DETACH DELETE r, CASE WHEN r.x = 0 THEN t END"},
	{"condition in the DELETE of another node", "MATCH (n:OvN {id:'n'}), (t:OvT {id:'t'}) DETACH DELETE CASE WHEN n.x = 0 THEN t END"},
	{"node of a list chosen in the DELETE of its relationship", "MATCH (:OvM {id:'n'})-[r:HAS]->(), (t:OvT {id:'t'}), (u:OvT {id:'u'}) DETACH DELETE r, [t, u][r.x]"},
	{"condition in a DELETE that a FOREACH holds", "MATCH (:OvM {id:'n'})-[r:HAS]->(), (t:OvT {id:'alone'}) FOREACH (i IN [1] | DELETE r, CASE WHEN r.x = 0 THEN t END)"},
	{"condition in a DELETE that a CALL holds", "MATCH (:OvM {id:'n'})-[r:HAS]->(), (t:OvT {id:'alone'}) CALL (r, t) { DELETE CASE WHEN r.x = 0 THEN t END, r }"},
	{"key of a REMOVE that writes its node, too", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) REMOVE m[CASE n.x WHEN 0 THEN 'present' ELSE 'none' END], n.y"},
	{"label of a REMOVE that writes its node, too", "MATCH (n:OvN {id:'n'}), (t:OvT {id:'t'}) REMOVE t:$(CASE WHEN n.x = 0 THEN 'Tagged' ELSE 'None' END), n.y"},
	{"value in a SET that writes its node, too", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) SET m.copy = n.x, n.turn = 1"},
	{"value in a SET before the SET of its node", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) SET m.copy = n.x SET n.turn = 1"},
	{"value in a CREATE before the SET of its node", "MATCH (n:OvN {id:'n'}) CREATE (:OvC {copy:n.x}) SET n.turn = 1"},
	{"value in the pattern of a MERGE that writes its node", "MATCH (n:OvN {id:'n'}) MERGE (c:OvC {copy:n.x}) ON CREATE SET n.turn = 1"},
	{"value in the pattern of a MERGE that found it and writes its node", "MATCH (n:OvN {id:'n'}) MERGE (t:OvT {copy:n.x - 1}) ON MATCH SET n.turn = 1, t.copy = 5"},
	{"value in the relationship of a MERGE that writes its node", "MATCH (n:OvN {id:'n'}), (t:OvT {id:'t'}) MERGE (t)-[:MADE {copy:n.x}]->(n) ON CREATE SET n.turn = 1"},
	{"condition in the list of a FOREACH that writes its node", "MATCH (n:OvN {id:'n'}), (t:OvT {id:'t'}) FOREACH (one IN CASE WHEN n.x = 0 THEN [n, t] ELSE [n] END | SET one.copy = 1)"},
	{"value kept before a CALL that writes", "MATCH (n:OvN {id:'n'}) WITH n, n.x AS old CALL (n, old) { SET n.y = old + 1 }"},
	{"condition before a CALL that writes", "MATCH (n:OvN {id:'n'}) WHERE n.x = 0 CALL (n) { SET n.y = 1 }"},
	{"condition before a CALL with a UNION that writes", "MATCH (n:OvN {id:'n'}) WHERE n.x = 0 CALL (n) { SET n.y = 1 RETURN 1 AS z UNION ALL RETURN 2 AS z } RETURN count(z)"},
	{"end node in a list", "MATCH (:OvM {id:'n'})-[r:OF]->() WITH [endNode(r)] AS ns CREATE (:OvC {copy:ns[0].x})"},
	{"end node in a map", "MATCH (:OvM {id:'n'})-[r:OF]->() WITH {n:endNode(r)} AS e CREATE (:OvC {copy:e.n.x})"},
	{"end node collected", "MATCH (:OvM {id:'n'})-[r:OF]->() WITH collect(endNode(r)) AS ns CREATE (:OvC {copy:ns[0].x})"},
	{"end node read in place", "MATCH (:OvM {id:'n'})-[r:OF]->() CREATE (:OvC {copy:endNode(r).x})"},
	{"end node read in a condition", "MATCH (m:OvM {id:'n'})-[r:OF]->() WHERE endNode(r).x = 0 SET m.copy = 0"},
	{"end node returned by a CALL", "MATCH (:OvM {id:'n'})-[r:OF]->() CALL (r) { RETURN endNode(r) AS e } CREATE (:OvC {copy:e.x})"},
	{"pattern comprehension over a relationship", "MATCH (m:OvM {id:'n'}) WITH [(m)-[:OF]->(k) | k.x] AS xs CREATE (:OvC {copy:xs[0]})"},
	{"node of a pattern comprehension over a relationship", "MATCH (m:OvM {id:'n'}) WITH [(m)-[:OF]->(k) | k] AS ks CREATE (:OvC {copy:ks[0].x})"},
	{"condition of a pattern comprehension over a relationship", "MATCH (m:OvM {id:'n'}) WITH size([(m)-[:OF]->(:OvN {x:0}) | 1]) AS free CREATE (:OvC {copy:free - 1})"},
	{"pattern predicate over a relationship", "MATCH (m:OvM {id:'n'}) WHERE (m)-[:HAS {x:0}]->() CREATE (:OvC {copy:0})"},
	{"label in a pattern predicate over a relationship", "MATCH (m:OvM {id:'n'}) WHERE (m)-[:OF]->(:Free) CREATE (:OvC {copy:0})"},
	{"pattern predicate over a relationship, behind another", "MATCH (h:OvK)<-[:HAS]-(m:OvM) WHERE (m)-[:OF]->(:Free) CREATE (:OvC {copy:0})"},
	{"count in a COLLECT", "WITH COLLECT { MATCH (k:Free) RETURN count(k) } AS free CREATE (:OvC {copy:free[0] - 1})"},
	{"value of a statement a procedure runs", "CALL apoc.cypher.run('MATCH (k:OvN) RETURN k.x AS v', {}) YIELD value CREATE (:OvC {copy:value.v})"},
	{"value of a statement a procedure runs for a row", "MATCH (m:OvM {id:'n'}) CALL apoc.cypher.run('MATCH (k:OvN) RETURN k.x AS v', {}) YIELD value CREATE (:OvC {copy:value.v})"},
	{"count of a statement a procedure runs", "MATCH (m:OvM {id:'n'}) CALL apoc.cypher.run('MATCH (k:Free) RETURN count(k) AS c', {}) YIELD value CREATE (:OvC {copy:value.c - 1})"},
	{"node of a statement a procedure runs", "CALL apoc.cypher.run('MATCH (k:OvN) RETURN k', {}) YIELD value CREATE (:OvC {copy:value.k.x})"},
	{"value handed to a statement a procedure runs", "MATCH (n:OvN {id:'n'}) WITH n.x AS v CALL apoc.cypher.doIt('CREATE (:OvC {copy:$v})', {v:v}) YIELD value RETURN count(value)"},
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
	{"CALL that writes under an outer pattern", "MATCH (n:OvN {id:'n', x:0}) CALL { CREATE (:OvC {copy:0}) }"},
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
	{"value that chooses the target beside its own node", "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WITH n, CASE WHEN n.x = 0 THEN m END AS c SET c.copy = 0, n.turn = 1"},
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
	seedOldValues(t, setup)
	return store, setup
}

func seedOldValues(t *testing.T, setup *StorageExecutor) {
	t.Helper()
	for _, statement := range []string{
		"CREATE CONSTRAINT FOR (n:OvN) REQUIRE n.id IS UNIQUE",
		"CREATE (n:OvN:Free {id:'n', x:0}), (m:OvM {id:'n', copy:-1, present:1})-[:HAS {x:0}]->(:OvK {id:'n'}), (m)-[:OF]->(n)",
		"CREATE (t:OvT:Tagged {id:'t', copy:-1})-[:TIED {copy:-1}]->(:OvT {id:'u'}), (:OvT {id:'alone'})",
	} {
		_, err := setup.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
}

func TestWriteOnAnOldValueIsRefusedInEveryForm(t *testing.T) {
	for _, form := range oldValueForms {
		t.Run(form.name, func(t *testing.T) {
			state := func(setup *StorageExecutor) [][]any {
				rows, err := setup.Execute(t.Context(), oldValueState, nil)
				require.NoError(t, err)
				return rows.Rows
			}
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), oldValueChange, nil)
			require.NoError(t, err)

			want := state(setup)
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
				_, err = freshSetup.Execute(t.Context(), oldValueChange, nil)
				require.NoError(t, err)
				_, err = NewStorageExecutor(fresh).Execute(t.Context(), form.write, nil)
				require.NoError(t, err)
				want = state(freshSetup)
			}
			require.Equal(t, want, state(setup), "no write from the old value, and the peer's change stays")
		})
	}
}

// The peer's change can also come after the statement. The commit is refused
// then, unless the statement has locked what the peer changes: the peer waits.
func TestWriteOnAValueChangedBeforeTheCommitIsRefusedInEveryForm(t *testing.T) {
	for _, form := range oldValueForms {
		t.Run(form.name, func(t *testing.T) {
			store, setup := newOldValueStore(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), form.write, nil)
			require.NoError(t, err)
			waiting, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			if _, err = setup.Execute(waiting, oldValueChange, nil); err != nil {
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

// A procedure that writes is a clause that writes: its commit is refused when what its
// row or its arguments read has changed. The peer leaves its target alone here.
func TestProcedureThatWritesDependsOnWhatItsRowRead(t *testing.T) {
	const vector = "CALL db.create.setNodeVectorProperty(t, 'vector', "
	for _, write := range []string{
		"MATCH (n:OvN {id:'n'}), (t:Target) " + vector + "[n.x, 1.0]) RETURN count(t)",
		"MATCH (n:OvN {id:'n', x:0}), (t:Target) " + vector + "[1.0, 1.0]) RETURN count(t)",
		"MATCH (n:OvN {id:'n'}), (t:Target) SET t.turn = 1 WITH n, t " + vector + "[n.x, 1.0]) RETURN count(t)",
		"MATCH (t:Target) " + vector + "[COUNT { MATCH (n:OvN {x:0}) }, 1.0]) RETURN count(t)",
	} {
		for _, late := range []bool{false, true} {
			for change, conflict := range map[string]bool{"SET n.x = 1": true, "SET n.seen = 1": false} {
				t.Run(fmt.Sprintf("%s, %s, after the statement %t", write, change, late), func(t *testing.T) {
					store, setup := newOldValueStore(t)
					_, err := setup.Execute(t.Context(), "CREATE (:Target)", nil)
					require.NoError(t, err)
					writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
					_, err = writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
					require.NoError(t, err)
					peer := func() {
						_, err := setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) "+change, nil)
						require.NoError(t, err)
					}
					if !late {
						peer()
					}
					_, err = writer.Execute(t.Context(), write, nil)
					require.NoError(t, err)
					if late {
						peer()
					}
					_, err = writer.Execute(t.Context(), "COMMIT", nil)
					if conflict {
						require.ErrorIs(t, err, storage.ErrConflict)
						return
					}
					require.NoError(t, err)
				})
			}
		}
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
			if strings.Contains(form.name, "of a statement a procedure runs") {
				// That text is not the statement's: its nodes are compared as a whole.
				require.ErrorIs(t, err, storage.ErrConflict)
				return
			}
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

// A node that a statement found counts as well when it has no label and no
// condition, with a name and without one. Which properties it has does not.
func TestDeletedNodeIsNoticedWithoutALabel(t *testing.T) {
	for _, write := range []string{
		"MATCH (n) WITH count(*) AS c CREATE (:Count {c:c})",
		"MATCH () WITH count(*) AS c CREATE (:Count {c:c})",
		"MATCH (n), (o:Other) WITH count(*) AS c CREATE (:Count {c:c})",
		"MATCH (), (o:Other) WITH count(*) AS c CREATE (:Count {c:c})",
		"MATCH p = (n) WITH count(*) AS c CREATE (:Count {c:c})",
		"OPTIONAL MATCH (n) WITH count(*) AS c CREATE (:Count {c:c})",
		"MATCH (o:Other) WITH COUNT { MATCH (n) } AS c CREATE (:Count {c:c})",
		"MATCH (o:Other) WHERE EXISTS { MATCH (n) WHERE n:Lone OR n:None } CREATE (:Count {c:1})",
	} {
		for change, conflict := range map[string]bool{"DELETE l": true, "SET l.seen = 1": false} {
			for _, late := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, %s, after the statement %t", write, change, late), func(t *testing.T) {
					store, setup := newMergeRaceStore(t)
					_, err := setup.Execute(t.Context(), "CREATE (:Lone), (:Other)", nil)
					require.NoError(t, err)
					writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
					_, err = writer.Execute(t.Context(), "MATCH (o:Other) RETURN o.x", nil)
					require.NoError(t, err)
					peer := func() {
						_, err := setup.Execute(t.Context(), "MATCH (l:Lone) "+change, nil)
						require.NoError(t, err)
					}
					if !late {
						peer()
					}
					_, err = writer.Execute(t.Context(), write, nil)
					require.NoError(t, err)
					if late {
						peer()
					}
					_, err = writer.Execute(t.Context(), "COMMIT", nil)
					if conflict {
						require.ErrorIs(t, err, storage.ErrConflict)
						return
					}
					require.NoError(t, err)
				})
			}
		}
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

// A value read of a node before the statement locks it is the old one, also when
// the statement only returns it: two clients must not draw the same number. A
// value that has not changed does not refuse the statement.
func TestValueKeptBeforeTheLockIsNotReturnedWhenItIsOld(t *testing.T) {
	const kept = "MATCH (n:OvN {id:'n'}) WITH n, n.x AS number "
	for _, write := range []string{
		kept + "SET n.x = n.x + 1 RETURN number",
		kept + "SET n.turn = 1 RETURN number",
		kept + "REMOVE n:Free RETURN number",
		kept + "SET n.turn = 1 RETURN number ORDER BY number",
		"MATCH (n:OvN {id:'n'}) WITH n, [n.x] AS numbers SET n.x = n.x + 1 RETURN numbers[0]",
	} {
		for change, conflict := range map[string]bool{"SET n.x = 5": true, "SET n.y = 5": false} {
			t.Run(write+", "+change, func(t *testing.T) {
				store, setup := newOldValueStore(t)
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
				require.NoError(t, err)
				_, err = setup.Execute(t.Context(), "MATCH (n:OvN {id:'n'}) "+change, nil)
				require.NoError(t, err)
				result, err := writer.Execute(t.Context(), write, nil)
				require.NoError(t, err)
				_, err = writer.Execute(t.Context(), "COMMIT", nil)
				if conflict {
					require.ErrorIs(t, err, storage.ErrConflict)
					return
				}
				require.NoError(t, err)
				require.Equal(t, [][]any{{int64(0)}}, result.Rows)
			})
		}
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

// A shortest path reads its inner nodes in the transaction: as they were at
// BEGIN, with what the transaction has written.
func TestInnerNodeOfAShortestPathIsReadInTheTransaction(t *testing.T) {
	const read = "MATCH (a:P {id:'a'}), (c:P {id:'c'}) MATCH p = shortestPath((a)-[:R*]->(c)) RETURN nodes(p)[1].x, nodes(p)[1].y"
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(t.Context(), "CREATE (:P {id:'a'})-[:R]->(:P {id:'b', x:0, y:0})-[:R]->(:P {id:'c'})", nil)
	require.NoError(t, err)
	for _, written := range []bool{false, true} {
		writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
		if written {
			_, err = writer.Execute(t.Context(), "MATCH (b:P {id:'b'}) SET b.y = 7", nil)
			require.NoError(t, err)
		} else {
			_, err = writer.Execute(t.Context(), "MATCH (b:P {id:'b'}) RETURN b.x", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), "MATCH (b:P {id:'b'}) SET b.x = 1", nil)
			require.NoError(t, err)
		}
		got, err := writer.Execute(t.Context(), read, nil)
		require.NoError(t, err)
		want := [][]any{{int64(0), int64(0)}}
		if written {
			want = [][]any{{int64(1), int64(7)}}
		}
		require.Equal(t, want, got.Rows)
		_, err = writer.Execute(t.Context(), "ROLLBACK", nil)
		require.NoError(t, err)
	}
}

// Each row depends on what that row received: a change of a node that another
// row of the same statement was about does not refuse the write.
func TestRowsDependOnTheirOwnNodesOnly(t *testing.T) {
	for _, tc := range []struct {
		name, write string
		// looked: what the body of a subquery looked at counts for every row it is
		// evaluated for, also the candidates it turned away, and so does what a group
		// was made of that a later WHERE turns away.
		looked bool
	}{
		{"MATCH and WITH", "MATCH (k:T) WITH k WHERE k.id = 'a' CREATE (:C {copy:k.x})", false},
		{"label and key", "MATCH (k:T) WHERE k.id = 'a' CREATE (:C {copy:k.x})", false},
		{"CALL", "CALL { MATCH (k:T) RETURN k.id AS id, k.x AS x } WITH id, x WHERE id = 'a' CREATE (:C {copy:x})", true},
		{"CALL of the node", "CALL { MATCH (k:T) RETURN k } WITH k WHERE k.id = 'a' CREATE (:C {copy:k.x})", true},
		{"group of an aggregation", "MATCH (k:T) WITH k.id AS id, sum(k.x) AS x WITH id, x WHERE id = 'a' CREATE (:C {copy:x})", true},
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

// A count is a dependency like the nodes and relationships it counts, by whichever
// way the statement takes it: no counter answers a statement that writes.
func TestCountsOfAStatementThatWritesAreDependencies(t *testing.T) {
	for _, count := range []string{
		"MATCH (a:P) WITH count(*) AS c", "MATCH (a:P) WITH count(a) AS c", "MATCH (n) WHERE n:P WITH count(n) AS c",
		"MATCH (a:P {x:1}) WITH count(*) AS c", "MATCH (a:P) WITH a.x AS k, count(*) AS c WHERE k = 1 WITH c",
		"MATCH (:H)<-[:R]-() WITH count(*) AS c", "MATCH ()-[r:R]->() WITH count(r) AS c", "MATCH (a:P)-[r:R]->() WITH count(r) AS c",
		"MATCH ()-[r]->() WITH count(r) AS c",
		"WITH COUNT { MATCH (a:P) } AS c", "WITH COUNT { (:P)-[:R]->() } AS c", "MATCH (h:H) WITH COUNT { (h)<-[:R]-() } AS c",
		"WITH head(COLLECT { MATCH (a:P) RETURN count(a) }) AS c", "WITH head(COLLECT { MATCH ()-[r:R]->() RETURN count(r) }) AS c",
		"CALL { MATCH (a:P) RETURN count(a) AS c } WITH c", "CALL { MATCH ()-[r:R]->() RETURN count(*) AS c } WITH c",
		"CALL apoc.cypher.run('MATCH (a:P) RETURN count(a) AS c', {}) YIELD value WITH value.c AS c",
		"CALL apoc.cypher.run('MATCH ()-[r:R]->() RETURN count(r) AS c', {}) YIELD value WITH value.c AS c",
	} {
		for _, change := range []string{"MATCH (a:P {id:1}) DETACH DELETE a", "MATCH (a:P {id:1})-[r:R]->() DELETE r", "MATCH (a:P {id:1}) REMOVE a:P"} {
			t.Run(count+", "+change, func(t *testing.T) {
				write := count + " MATCH (t:T) SET t.s = c RETURN c"
				var alone, before any
				for _, moment := range []string{"alone, unchanged", "alone, changed", "before", "after"} {
					store, setup := newMergeRaceStore(t)
					run := func(by *StorageExecutor, statement string) (*ExecuteResult, error) {
						return by.Execute(t.Context(), statement, nil)
					}
					_, err := run(setup, "CREATE (:T {s:-1}), (:Other {v:0}), (h:H) WITH h UNWIND range(1, 3) AS i CREATE (:P {id:i, x:1})-[:R]->(h)")
					require.NoError(t, err)
					if strings.HasPrefix(moment, "alone") {
						if moment == "alone, changed" {
							_, err = run(setup, change)
							require.NoError(t, err)
						}
						result, err := run(setup, write)
						require.NoError(t, err)
						require.Len(t, result.Rows, 1)
						before, alone = alone, result.Rows[0][0]
						continue
					}
					writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
					_, err = run(writer, "MATCH (o:Other) RETURN o.v")
					require.NoError(t, err)
					if moment == "before" {
						_, err = run(setup, change)
						require.NoError(t, err)
					}
					result, err := run(writer, write)
					if moment == "after" {
						require.NoError(t, err)
						require.Equal(t, before, result.Rows[0][0])
						_, err = run(setup, change)
						require.NoError(t, err)
					}
					if err == nil {
						_, err = run(writer, "COMMIT")
					}
					if err != nil {
						require.ErrorIs(t, err, storage.ErrConflict)
						continue
					}
					stored, err := run(setup, "MATCH (t:T) RETURN t.s")
					require.NoError(t, err)
					require.Equal(t, [][]any{{alone}}, stored.Rows, "changed %s the statement", moment)
				}
			})
		}
	}
}

// Forms that are refused without need: the text names a property for a member of a
// list, a map or a path, or for a value that a CALL returns, and nothing tells the
// commit that this member or value was not used. A change of a property that the
// text does not name is accepted for these, too. A form that is accepted now has to
// go from here, and from the list in docs/user-guides/transactions.md.
func TestFormsRefusedWithoutNeed(t *testing.T) {
	const (
		nodes  = "MATCH (n:P) WITH n ORDER BY n.id WITH collect(n) AS nodes "
		path   = "MATCH p = (:P {id:'a'})-[:R]->(:P {id:'b'})-[:S]->(:H) "
		second = "MATCH (b:P {id:'b'}) SET b.%s = 1"
		edge   = "MATCH ()-[s:S]->() SET s.%s = 1"
	)
	for _, tc := range []struct{ name, write, change string }{
		{"list", nodes + "WITH [head(nodes), last(nodes)] AS box CREATE (:C {copy: head(box).x})", second},
		{"map", nodes + "WITH {picked: head(nodes), unused: last(nodes)} AS box CREATE (:C {copy: box.picked.x})", second},
		{"map, member under a name", nodes + "WITH {picked: head(nodes), unused: last(nodes)} AS box WITH box.picked AS chosen CREATE (:C {copy: chosen.x})", second},
		{"map, dynamic label", nodes + "WITH {picked: head(nodes), unused: last(nodes)} AS box CREATE (:$('C') {copy: box.picked.x})", second},
		{"list, dynamic label", nodes + "WITH [head(nodes), last(nodes)] AS box CREATE (:$('C') {copy: head(box).x})", second},
		{"map for each row of a batch", "UNWIND [0, 1] AS row MATCH (n:P) WITH row, n ORDER BY n.id WITH row, collect(n) AS nodes WITH {picked: head(nodes), unused: last(nodes)} AS box CREATE (:C {copy: box.picked.x})", second},
		{"first relationship of a path under a name", path + "WITH relationships(p) AS members WITH members[0].x AS v CREATE (:C {copy: v})", edge},
		{"head of the relationships of a path", path + "WITH head(relationships(p)).x AS v CREATE (:C {copy: v})", edge},
		{"first relationship of a path", path + "WITH relationships(p)[0].x AS v CREATE (:C {copy: v})", edge},
		{"first relationship of a path as a name", path + "WITH relationships(p) AS members WITH members[0] AS chosen WITH chosen.x AS v CREATE (:C {copy: v})", edge},
		{"value that a CALL returns and nothing uses", "MATCH (n:P {id:'b'}) CALL (n) { RETURN n AS s, n.x AS unused } WITH s AS alias, unused AS dropped CREATE (:C {copy: 0})", second},
	} {
		for _, named := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, named %t", tc.name, named), func(t *testing.T) {
				store, setup := newMergeRaceStore(t)
				_, err := setup.Execute(t.Context(), "CREATE (:P {id:'a', x:0})-[:R {x:0}]->(:P {id:'b', x:0})-[:S {x:0}]->(:H)", nil)
				require.NoError(t, err)
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				_, err = writer.Execute(t.Context(), tc.write, nil)
				require.NoError(t, err)
				property := "seen"
				if named {
					property = "x"
				}
				_, err = setup.Execute(t.Context(), fmt.Sprintf(tc.change, property), nil)
				require.NoError(t, err)
				_, err = writer.Execute(t.Context(), "COMMIT", nil)
				if named {
					require.ErrorIs(t, err, storage.ErrConflict, "accepted now, and no longer one of these")
				} else {
					require.NoError(t, err)
				}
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
