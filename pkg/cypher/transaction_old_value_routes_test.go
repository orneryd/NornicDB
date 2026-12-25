package cypher

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// oldValueBindings are the kinds of binding a condition or a value can stand
// on. match binds it, value reads what a peer changes through it, names are the
// variables a CALL imports for that, and lock writes the entity itself.
var oldValueBindings = []struct{ name, match, value, names, lock string }{
	{"node", "MATCH (n:OvN {id:'n'})", "n.x", "n", "SET n.turn = 1"},
	{"node with a condition", "MATCH (n:OvN {id:'n', x:0})", "[0][0]", "n", "SET n.turn = 1"},
	{"node with a WHERE, dropped", "MATCH (m:OvM {id:'n'}), (n:OvN {id:'n'}) WHERE n.x = 0 WITH m", "[0][0]", "m", lockOldValueNode},
	{"node with a label", "MATCH (n:Free)", "[0][0]", "n", "SET n.turn = 1"},
	{"node of an unwound row", "UNWIND ['n', 'none'] AS id MATCH (n:OvN {id:id})", "n.x", "n", "SET n.turn = 1"},
	{"no variable, node", "MATCH (:OvN {id:'n', x:0})", "[0][0]", "", lockOldValueNode},
	{"relationship", "MATCH (:OvM {id:'n'})-[r:HAS]->()", "r.x", "r", "SET r.turn = 1"},
	{"relationship with a condition", "MATCH (:OvM {id:'n'})-[r:HAS {x:0}]->()", "[0][0]", "r", "SET r.turn = 1"},
	{"relationship with a WHERE of its own", "MATCH (:OvM {id:'n'})-[r:HAS WHERE r.x = 0]->() WITH r", "[0][0]", "r", "SET r.turn = 1"},
	{"no variable, relationship", "MATCH (m:OvM {id:'n'})-[:HAS {x:0}]->()", "[0][0]", "m", lockOldValueRelationship},
	{"list of relationships", "MATCH (:OvM {id:'n'})-[rs:HAS*1..2]->()", "rs[0].x", "rs", lockOldValueRelationship},
	{"list of relationships with a condition", "MATCH (:OvM {id:'n'})-[rs:HAS*1..2 {x:0}]->()", "[0][0]", "rs", lockOldValueRelationship},
	{"list of relationships with a WHERE, dropped", "MATCH (m:OvM {id:'n'})-[rs:HAS*1..2]->() WHERE all(r IN rs WHERE r.x = 0) WITH m", "[0][0]", "m", lockOldValueRelationship},
	{"no variable, list of relationships", "MATCH (m:OvM {id:'n'})-[:HAS*1..2 {x:0}]->()", "[0][0]", "m", lockOldValueRelationship},
	{"quantified relationship with a condition", "MATCH (m:OvM {id:'n'})-[:HAS {x:0}]->{1,2}(:OvK)", "[0][0]", "m", lockOldValueRelationship},
	{"quantified relationship with a WHERE of its own", "MATCH (m:OvM {id:'n'})-[r:HAS WHERE r.x = 0]->{1,2}(:OvK) WITH m", "[0][0]", "m", lockOldValueRelationship},
	{"path, its relationship", "MATCH p = (:OvM {id:'n'})-[:HAS]->()", "relationships(p)[0].x", "p", lockOldValueRelationship},
	{"path, its node", "MATCH p = (:OvM {id:'n'})-[:OF]->(:OvN)", "nodes(p)[1].x", "p", lockOldValueNode},
	{"path with a WHERE, dropped", "MATCH p = (m:OvM {id:'n'})-[:HAS]->() WHERE relationships(p)[0].x = 0 WITH m", "[0][0]", "m", lockOldValueRelationship},
	{"path of variable length with a condition", "MATCH p = (:OvM {id:'n'})-[:HAS*1..2 {x:0}]->()", "[0][0]", "p", lockOldValueRelationship},
	{"shortest path with a WHERE", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MATCH p = shortestPath((m)-[:HAS*1..2]->(k)) WHERE all(r IN relationships(p) WHERE r.x = 0)", "[0][0]", "p", lockOldValueRelationship},
	{"quantified path", "MATCH (:OvM {id:'n'}) ((a)-[q:HAS]->(b)){1,2} (:OvK)", "q[0].x", "q", lockOldValueRelationship},
	{"quantified path with a WHERE", "MATCH (m:OvM {id:'n'}) ((a)-[q:HAS]->(b) WHERE q.x = 0){1,2} (:OvK)", "[0][0]", "m", lockOldValueRelationship},
	{"no variable, quantified path with a condition", "MATCH (m:OvM {id:'n'}) (()-[:HAS {x:0}]->()){1,2} (:OvK)", "[0][0]", "m", lockOldValueRelationship},
	{"selected path with a condition", "MATCH p = ANY SHORTEST (m:OvM {id:'n'})-[:HAS {x:0}]->+(:OvK) WITH p", "[0][0]", "p", lockOldValueRelationship},
	{"selected path with a WHERE in its group", "MATCH ANY SHORTEST (m:OvM {id:'n'}) ((a)-[q:HAS]->(b) WHERE q.x = 0){1,2} (:OvK) WITH m", "[0][0]", "m", lockOldValueRelationship},
	{"no variable, relationship in a product", "MATCH (m:OvM {id:'n'}), (:OvM {id:'n'})-[:HAS {x:0}]->()", "[0][0]", "m", lockOldValueRelationship},
	{"optional, no variable, product", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (:OvN {id:'n', x:0}), (k:OvK {id:'n'})", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k", lockOldValueNode},
	{"list", "MATCH (n:OvN {id:'n'}) WITH collect(n) AS ns", "ns[0].x", "ns", lockOldValueNode},
	{"list with a WHERE, dropped", "MATCH (n:OvN {id:'n'}) WITH collect(n) AS ns WHERE ns[0].x = 0 WITH 1 AS one", "[0][0]", "one", lockOldValueNode},
	{"map", "MATCH (n:OvN {id:'n'}) WITH {n:n} AS e", "e.n.x", "e", lockOldValueNode},
	{"optional node", "OPTIONAL MATCH (n:OvN {id:'n'})", "n.x", "n", "SET n.turn = 1"},
	{"optional node with a condition", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (n:OvN {id:'n', x:0})", "CASE WHEN n IS NULL THEN 1 ELSE 0 END", "n", lockOldValueNode},
	{"optional relationship", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[r:HAS]->()", "r.x", "r", "SET r.turn = 1"},
	{"optional relationship with a condition, dropped", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[r:HAS {x:0}]->(k) WITH k", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k", lockOldValueRelationship},
	{"optional relationship with a WHERE, dropped", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[r:HAS]->(k) WHERE r.x = 0 WITH k", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k", lockOldValueRelationship},
	{"optional, no variable, relationship", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[:HAS {x:0}]->(k)", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k", lockOldValueRelationship},
	{"optional list of relationships with a condition", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[rs:HAS*1..2 {x:0}]->()", "CASE WHEN rs IS NULL THEN 1 ELSE 0 END", "rs", lockOldValueRelationship},
	{"optional, no variable, list of relationships", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[:HAS*1..2 {x:0}]->(k)", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k", lockOldValueRelationship},
	{"optional quantified path with a WHERE", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m) ((a)-[q:HAS]->(b) WHERE q.x = 0){1,2} (k:OvK) WITH k", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k", lockOldValueRelationship},
	{"list of relationships in a pattern comprehension", "MATCH (m:OvM {id:'n'}) WITH size([(m)-[:HAS*1..2 {x:0}]->() | 1]) AS c", "c - 1", "c", lockOldValueRelationship},
	{"list of relationships in a pattern predicate", "MATCH (m:OvM {id:'n'}) WHERE (m)-[:HAS*1..2 {x:0}]->()", "[0][0]", "m", lockOldValueRelationship},
	{"list of relationships in an EXISTS", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { (m)-[:HAS*1..2 {x:0}]->() }", "[0][0]", "m", lockOldValueRelationship},
	{"list of relationships in a COUNT", "MATCH (m:OvM {id:'n'}) WITH COUNT { (m)-[:HAS*1..2 {x:0}]->() } AS c", "c - 1", "c", lockOldValueRelationship},
	{"quantified path in an EXISTS", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (m) ((a)-[q:HAS]->(b) WHERE q.x = 0){1,2} (:OvK) }", "[0][0]", "m", lockOldValueRelationship},
	{"optional relationship in an EXISTS", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (m) OPTIONAL MATCH (m)-[r:HAS {x:0}]->(k) WITH k WHERE k IS NOT NULL RETURN k }", "[0][0]", "m", lockOldValueRelationship},
}

const (
	lockOldValueNode         = "MATCH (held:OvN {id:'n'}) SET held.turn = 1"
	lockOldValueRelationship = "MATCH (:OvM {id:'n'})-[held:HAS]->() SET held.turn = 1"
)

// oldValueRoutesToAWrite are the ways the value, %[1]s, reaches a write.
var oldValueRoutesToAWrite = []struct{ name, tail string }{
	{"in place", "CREATE (:OvC {copy:%[1]s})"},
	{"MERGE key", "MERGE (:OvC {copy:%[1]s})"},
	{"WITH", "WITH %[1]s AS v CREATE (:OvC {copy:v})"},
	{"WITH DISTINCT", "WITH DISTINCT %[1]s AS v CREATE (:OvC {copy:v})"},
	{"WITH ORDER BY LIMIT", "WITH %[1]s AS v ORDER BY v LIMIT 1 CREATE (:OvC {copy:v})"},
	{"WITH SKIP LIMIT", "WITH %[1]s AS v SKIP 0 LIMIT 5 CREATE (:OvC {copy:v})"},
	{"sum", "WITH sum(%[1]s) AS v CREATE (:OvC {copy:v})"},
	{"min", "WITH min(%[1]s) AS v CREATE (:OvC {copy:v})"},
	{"collect", "WITH collect(%[1]s) AS vs CREATE (:OvC {copy:vs[0]})"},
	{"count of a CASE", "WITH count(CASE WHEN %[1]s = 0 THEN 1 END) AS v CREATE (:OvC {copy:v})"},
	{"count of admitted rows", "WITH * WHERE %[1]s = 0 WITH count(*) AS v CREATE (:OvC {copy:v})"},
	{"grouping key", "WITH %[1]s AS v, count(*) AS c CREATE (:OvC {copy:v + c})"},
	{"UNWIND", "UNWIND [%[1]s] AS v CREATE (:OvC {copy:v})"},
	{"FOREACH", "FOREACH (v IN [%[1]s] | CREATE (:OvC {copy:v}))"},
	{"LET", "LET v = %[1]s CREATE (:OvC {copy:v})"},
	{"FILTER", "FILTER %[1]s = 0 CREATE (:OvC {copy:0})"},
	{"WHERE of the WITH that drops it", "WITH 1 AS kept WHERE %[1]s = 0 CREATE (:OvC {copy:kept})"},
	{"CALL", "CALL (%[2]s) { RETURN %[1]s AS v } CREATE (:OvC {copy:v})"},
	{"CALL with a UNION", "CALL (%[2]s) { RETURN %[1]s AS v UNION RETURN %[1]s AS v } CREATE (:OvC {copy:v})"},
	{"CALL with an aggregation", "CALL (%[2]s) { RETURN sum(%[1]s) AS v } CREATE (:OvC {copy:v})"},
	{"CALL that writes", "CALL (%[2]s) { WITH %[1]s AS v CREATE (:OvC {copy:v}) }"},
	{"CALL that drops it before it writes", "CALL (%[2]s) { WITH 1 AS other CREATE (:OvC {copy:%[1]s}) }"},
	{"CALL that finds nothing and writes", "CALL (%[2]s) { MATCH (z:OvZ) WITH count(z) AS found CREATE (:OvC {copy:%[1]s + found}) }"},
	{"COLLECT", "WITH COLLECT { RETURN %[1]s } AS vs CREATE (:OvC {copy:vs[0]})"},
	{"COLLECT that drops it", "WITH COLLECT { WITH 1 AS other RETURN %[1]s } AS vs CREATE (:OvC {copy:vs[0]})"},
	{"COLLECT that finds nothing", "WITH COLLECT { MATCH (z:OvZ) WITH count(z) AS found RETURN %[1]s + found } AS vs CREATE (:OvC {copy:vs[0]})"},
}

// oldValueWrites are the kinds of write the value, %[1]s, can end in or decide,
// beside the CREATE of the routes: what the clause sets, which label or key it
// takes, which entity it is for and whether it happens.
var oldValueWrites = []struct{ name, tail string }{
	{"SET", "MATCH (t:OvT {id:'t'}) SET t.copy = %[1]s"},
	{"SET by a key", "MATCH (t:OvT {id:'t'}) SET t['copy'] = %[1]s"},
	{"SET +=", "MATCH (t:OvT {id:'t'}) SET t += {copy:%[1]s}"},
	{"SET a map", "MATCH (t:OvT {id:'t'}) SET t = {id:'t', copy:%[1]s}"},
	{"SET a label", "MATCH (t:OvT {id:'t'}) SET t:$(CASE WHEN %[1]s = 0 THEN 'Low' ELSE 'High' END)"},
	{"SET a chosen node", "MATCH (t:OvT {id:'t'}) WITH CASE WHEN %[1]s = 0 THEN t END AS chosen SET chosen.copy = 0"},
	{"REMOVE a property", "MATCH (t:OvT {id:'t'}) REMOVE t[CASE WHEN %[1]s = 0 THEN 'copy' ELSE 'none' END]"},
	{"REMOVE a label", "MATCH (t:OvT {id:'t'}) REMOVE t:$(CASE WHEN %[1]s = 0 THEN 'Tagged' ELSE 'None' END)"},
	{"REMOVE from a chosen node", "MATCH (t:OvT {id:'t'}) WITH CASE WHEN %[1]s = 0 THEN t END AS chosen REMOVE chosen.copy"},
	{"MERGE a relationship", "MATCH (t:OvT {id:'t'}), (u:OvT {id:'u'}) MERGE (t)-[:MADE {copy:%[1]s}]->(u)"},
	{"MERGE a path", "MATCH (t:OvT {id:'t'}) MERGE (t)-[:MADE {copy:%[1]s}]->(:OvC)-[:MADE]->(:OvC)"},
	{"ON CREATE SET", "MERGE (t:OvT {id:'new'}) ON CREATE SET t.copy = %[1]s"},
	{"ON MATCH SET", "MERGE (t:OvT {id:'t'}) ON MATCH SET t.copy = %[1]s"},
	{"ON CREATE SET of a relationship", "MATCH (t:OvT {id:'t'}), (u:OvT {id:'u'}) MERGE (u)-[tie:TIED]->(t) ON CREATE SET tie.copy = %[1]s"},
	{"ON MATCH SET of a relationship", "MATCH (t:OvT {id:'t'}), (u:OvT {id:'u'}) MERGE (t)-[tie:TIED]->(u) ON MATCH SET tie.copy = %[1]s"},
	{"DELETE under a condition", "MATCH (t:OvT {id:'alone'}) WHERE %[1]s = 0 DELETE t"},
	{"DELETE a chosen relationship", "MATCH (:OvT {id:'t'})-[tie:TIED]->() WITH CASE WHEN %[1]s = 0 THEN tie END AS chosen DELETE chosen"},
	{"DETACH DELETE a chosen node", "MATCH (t:OvT {id:'t'}) WITH CASE WHEN %[1]s = 0 THEN t END AS chosen DETACH DELETE chosen"},
	{"DETACH DELETE an expression", "MATCH (t:OvT {id:'t'}) DETACH DELETE CASE WHEN %[1]s = 0 THEN t END"},
	{"FOREACH with a SET", "MATCH (t:OvT {id:'t'}) FOREACH (v IN [%[1]s] | SET t.copy = v)"},
	{"FOREACH with a DELETE", "MATCH (t:OvT {id:'t'}) FOREACH (chosen IN CASE WHEN %[1]s = 0 THEN [t] ELSE [] END | DETACH DELETE chosen)"},
	{"CALL with a SET", "MATCH (t:OvT {id:'t'}) WITH *, %[1]s AS v CALL (t, v) { SET t.copy = v }"},
	{"CALL with a DELETE", "MATCH (t:OvT {id:'t'}) WITH *, %[1]s AS v CALL (t, v) { WITH t WHERE v = 0 DETACH DELETE t }"},
	{"procedure on a node", "MATCH (t:OvT {id:'t'}) CALL db.create.setNodeVectorProperty(t, 'copy', [%[1]s, 1.0])"},
	{"procedure on a relationship", "MATCH (:OvT {id:'t'})-[tie:TIED]->() CALL db.create.setRelationshipVectorProperty(tie, 'copy', [%[1]s, 1.0])"},
	{"apoc.cypher.doIt", "CALL apoc.cypher.doIt('CREATE (:OvC {copy:$v})', {v:%[1]s}) YIELD value RETURN count(value) AS c"},
	{"apoc.cypher.run", "CALL apoc.cypher.run('CREATE (:OvC {copy:$v})', {v:%[1]s}) YIELD value RETURN count(value) AS c"},
	{"apoc.cypher.doitall", "CALL apoc.cypher.doitall('CREATE (:OvC {copy:$v})', {v:%[1]s}) YIELD value RETURN count(value) AS c"},
	{"apoc.cypher.runMany", "CALL apoc.cypher.runMany('CREATE (:OvC {copy:$v}); CREATE (:OvC)', {v:%[1]s}) YIELD row RETURN count(row) AS c"},
	{"apoc.periodic.iterate", "CALL apoc.periodic.iterate('RETURN 1 AS one', 'CREATE (:OvC {copy:$v})', {params:{v:%[1]s}}) YIELD total RETURN total"},
	{"apoc.periodic.commit", "CALL apoc.periodic.commit('MERGE (c:OvC {copy:$v}) ON MATCH SET c.copy = $v RETURN 0 AS more', {v:%[1]s}) YIELD updates RETURN updates"},
}

// oldValueCalls are statements that a procedure call begins. Its arguments find
// the value by themselves, as the query %[5]s. whole marks one that a text of the
// procedure's finds it for.
var oldValueCalls = []struct {
	name, statement string
	whole           bool
}{
	{"on a node", "CALL db.create.setNodeVectorProperty(head(COLLECT { MATCH (t:OvT {id:'t'}) RETURN t }), 'copy', [coalesce(head(COLLECT { %[5]s }), 9), 1.0])", false},
	{"on a relationship", "CALL db.create.setRelationshipVectorProperty(head(COLLECT { MATCH (:OvT {id:'t'})-[tie:TIED]->() RETURN tie }), 'copy', [coalesce(head(COLLECT { %[5]s }), 9), 1.0])", false},
	{"apoc.cypher.doIt", "CALL apoc.cypher.doIt('CREATE (:OvC {copy:$v})', {v:head(COLLECT { %[5]s })})", false},
	{"apoc.cypher.run", "CALL apoc.cypher.run('CREATE (:OvC {copy:$v})', {v:head(COLLECT { %[5]s })})", false},
	{"a clause after it writes", "CALL apoc.cypher.run('RETURN $v AS v', {v:head(COLLECT { %[5]s })}) YIELD value CREATE (:OvC {copy:value.v})", false},
	{"apoc.periodic.iterate", "CALL apoc.periodic.iterate(\"%[5]s AS v\", 'CREATE (:OvC {copy:$v})', {})", true},
}

// oldValueOwnWrites are the kinds of write a statement can make to a node or a
// relationship, %[6]s, whose old value it returns after that. whole marks those
// that also write or read what another client changes beside it: they delete the
// relationships of a node with it, a procedure stores the image it was given, and
// what the text of a procedure reads is compared as a whole.
var oldValueOwnWrites = []struct {
	name, node, relationship string
	whole                    bool
}{
	{"SET +=", "SET %[6]s += {turn:1}", "SET %[6]s += {turn:1}", false},
	{"SET a label", "SET %[6]s:Taken", "", false},
	{"REMOVE a property", "REMOVE %[6]s.y", "REMOVE %[6]s.y", false},
	{"REMOVE a label", "REMOVE %[6]s:Taken", "", false},
	{"ON MATCH SET", "MERGE (again:OvN {id:'n'}) ON MATCH SET again.turn = 1",
		"MATCH (start:OvM {id:'n'}), (end:OvK {id:'n'}) MERGE (start)-[again:HAS]->(end) ON MATCH SET again.turn = 1", false},
	{"DELETE", "MATCH (%[6]s)-[tie]-() DELETE tie, %[6]s", "DELETE %[6]s", true},
	{"DETACH DELETE", "DETACH DELETE %[6]s", "WITH *, startNode(%[6]s) AS start DETACH DELETE start", true},
	{"FOREACH with a DELETE", "FOREACH (gone IN [%[6]s] | DETACH DELETE gone)", "FOREACH (gone IN [%[6]s] | DELETE gone)", true},
	{"CALL with a DELETE", "CALL (%[6]s) { DETACH DELETE %[6]s }", "CALL (%[6]s) { DELETE %[6]s }", true},
	{"procedure", "CALL db.create.setNodeVectorProperty(%[6]s, 'vector', [1.0, 2.0])", "CALL db.create.setRelationshipVectorProperty(%[6]s, 'vector', [1.0, 2.0])", true},
	{"apoc.cypher.doIt", "CALL apoc.cypher.doIt(\"MATCH (h:OvN {id:'n'}) SET h.turn = 1 RETURN 1 AS one\", {}) YIELD value",
		"CALL apoc.cypher.doIt(\"MATCH (:OvM {id:'n'})-[h:HAS]->() SET h.turn = 1 RETURN 1 AS one\", {}) YIELD value", true},
	{"apoc.cypher.run", "CALL apoc.cypher.run(\"MATCH (h:OvN {id:'n'}) DETACH DELETE h RETURN 1 AS one\", {}) YIELD value",
		"CALL apoc.cypher.run(\"MATCH (:OvM {id:'n'})-[h:HAS]->() DELETE h RETURN 1 AS one\", {}) YIELD value", true},
}

// oldValueReturns are the ways the old value is then returned.
var oldValueReturns = []struct{ name, tail string }{
	{"", "RETURN old"},
	{", sum", "RETURN sum(old) AS v"},
	{", count of admitted rows", "WITH old WHERE old = 0 RETURN count(*) AS c"},
}

// oldValueRoutesToTheClient are the ways a value kept as old before %[3]s
// writes its entity leaves the statement.
var oldValueRoutesToTheClient = []struct{ name, tail string }{
	{"RETURN", "%[3]s RETURN old"},
	{"RETURN in a list and a map", "%[3]s RETURN [old] AS vs, {v:old} AS e"},
	{"RETURN in a CASE", "%[3]s RETURN CASE old WHEN 0 THEN 'free' ELSE 'taken' END AS v"},
	{"RETURN DISTINCT", "%[3]s RETURN DISTINCT old"},
	{"RETURN ORDER BY", "%[3]s RETURN old ORDER BY old"},
	{"RETURN LIMIT", "%[3]s RETURN old LIMIT 1"},
	{"RETURN *", "%[3]s WITH old RETURN *"},
	{"sum", "%[3]s RETURN sum(old) AS v"},
	{"avg", "%[3]s RETURN avg(old) AS v"},
	{"min", "%[3]s RETURN min(old) AS v"},
	{"max", "%[3]s RETURN max(old) AS v"},
	{"collect", "%[3]s RETURN collect(old) AS v"},
	{"collect DISTINCT", "%[3]s RETURN collect(DISTINCT old) AS v"},
	{"percentile", "%[3]s RETURN percentileDisc(old, 0.5) AS v"},
	{"count of a CASE", "%[3]s RETURN count(CASE WHEN old = 0 THEN 1 END) AS v"},
	{"sum in an expression", "%[3]s RETURN sum(old) + 1 AS v"},
	{"sum ORDER BY", "%[3]s RETURN sum(old) AS v ORDER BY v"},
	{"grouping key", "%[3]s RETURN old, count(*) AS c"},
	{"WITH and sum", "%[3]s WITH sum(old) AS v RETURN v"},
	{"WITH DISTINCT", "%[3]s WITH DISTINCT old RETURN old"},
	{"WITH WHERE", "%[3]s WITH old WHERE old = 0 RETURN 1 AS one"},
	{"WHERE of the WITH that drops it", "%[3]s WITH 1 AS kept WHERE old = 0 RETURN kept"},
	{"count of admitted rows", "%[3]s WITH old WHERE old = 0 RETURN count(*) AS c"},
	{"WITH ORDER BY LIMIT", "%[3]s WITH old ORDER BY old LIMIT 1 RETURN old"},
	{"UNWIND", "%[3]s UNWIND [old] AS v RETURN v"},
	{"LET", "%[3]s LET v = old RETURN v"},
	{"FILTER", "%[3]s FILTER old = 0 RETURN 1 AS one"},
	{"CALL", "%[3]s WITH old CALL (old) { RETURN old AS v } RETURN v"},
	{"CALL with a UNION", "%[3]s WITH old CALL (old) { RETURN old AS v UNION RETURN old AS v } RETURN v"},
	{"CALL with an aggregation", "%[3]s WITH old CALL (old) { RETURN sum(old) AS v } RETURN v"},
	{"COLLECT", "%[3]s RETURN COLLECT { RETURN old } AS v"},
	{"UNION", "%[3]s RETURN old UNION MATCH (m:OvM {id:'n'}) RETURN m.copy AS old"},
	{"write in a CALL", "CALL { %[4]s } RETURN old"},
	{"write in a CALL, sum", "CALL { %[4]s } RETURN sum(old) AS v"},
	{"write in a FOREACH, sum", "MATCH (held:OvN {id:'n'}), ()-[too:HAS]->() FOREACH (i IN [1] | SET held.turn = 1, too.turn = 1) RETURN sum(old) AS v"},
}

// oldValueRouteShare spreads the product of bindings and ways out over the
// slices of a test, one for each storage mode and moment: each runs every
// share-th pair, and the next slice others. With no more than there are bindings,
// each slice has every binding and every way out. With 1 it is the whole product.
var oldValueRouteShare = 46

// oldValueRoute is one statement of the product. whole is that of its kind of
// write, or marks a form that reads in the text of a procedure.
type oldValueRoute struct {
	name, write string
	whole       bool
	// condition marks a binding whose condition, not a value, is what changes.
	condition bool
}

// oldValueRoutes is every kind of binding with every way its value leaves it, as
// far as they are in the slice.
func oldValueRoutes(slice int) []oldValueRoute {
	var routes []oldValueRoute
	for index, binding := range oldValueBindings {
		relationship := strings.Contains(binding.lock, "held:HAS") || strings.HasPrefix(binding.lock, "SET r.")
		again := lockOldValueNode
		if relationship {
			again = lockOldValueRelationship
		}
		find, own, _ := strings.Cut(binding.lock, "SET ")
		own, _, _ = strings.Cut(own, ".")
		statement := strings.NewReplacer("%[1]s", binding.value, "%[2]s", binding.names, "%[3]s", binding.lock, "%[4]s", again,
			"%[5]s", binding.match+" RETURN "+binding.value, "%[6]s", own)
		way := 0
		add := func(name, write string, whole bool) {
			if (index+way+7*slice)%oldValueRouteShare == 0 {
				routes = append(routes, oldValueRoute{binding.name + ", " + name, statement.Replace(write), whole, !strings.Contains(binding.value, ".x")})
			}
			way++
		}
		for _, route := range slices.Concat(oldValueRoutesToAWrite, oldValueWrites) {
			add(route.name, binding.match+" "+route.tail, false)
		}
		for _, call := range oldValueCalls {
			add("in the arguments of a call, "+call.name, call.statement, call.whole)
		}
		for _, route := range oldValueRoutesToTheClient {
			add("returned, "+route.name, binding.match+" WITH *, %[1]s AS old "+route.tail, false)
		}
		for _, kind := range oldValueOwnWrites {
			write := kind.node
			if relationship {
				write = kind.relationship
			}
			for _, out := range oldValueReturns {
				if write != "" {
					add("returned after "+kind.name+out.name, binding.match+" WITH *, %[1]s AS old "+find+write+" "+out.tail, kind.whole)
				}
			}
		}
	}
	for index, form := range oldValueForms {
		if (index+slice)%min(oldValueRouteShare, 5) == 0 {
			routes = append(routes, oldValueFormRoute(form.name, form.write))
		}
	}
	return routes
}

func oldValueFormRoute(name, write string) oldValueRoute {
	return oldValueRoute{name, write, strings.Contains(name, "of a statement a procedure runs"),
		strings.HasPrefix(name, "condition") && !strings.Contains(write, "WITH") && strings.Contains(write, "SET n.")}
}

const (
	oldValueChange    = "MATCH (n:OvN {id:'n'}) SET n.x = 1 REMOVE n:Free WITH n MATCH (:OvM {id:'n'})-[r:HAS]->() SET r.x = 1"
	oldValueRestore   = "MATCH (n:OvN {id:'n'}) SET n.x = 0, n:Free WITH n MATCH (:OvM {id:'n'})-[r:HAS]->() SET r.x = 0"
	oldValueUnrelated = "MATCH (a:OvM {id:'n'})-[r]->(b) SET a.seen = 1, a:Seen, r.seen = 1, b.seen = 1, b:Seen"
	oldValueState     = "OPTIONAL MATCH (c:OvC) WITH count(c) AS created, collect(c.copy) AS copies " +
		"OPTIONAL MATCH (t:OvT) WITH created, copies, t ORDER BY t.id WITH created, copies, collect([t.id, t.copy, labels(t)]) AS targets " +
		"OPTIONAL MATCH (t:OvT)-[tie]->() WITH created, copies, targets, t, tie ORDER BY t.id, type(tie) WITH created, copies, targets, collect([t.id, type(tie), tie.copy]) AS ties " +
		"OPTIONAL MATCH (n:OvN {id:'n'}) OPTIONAL MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[r:HAS]->() " +
		"RETURN created, copies, targets, ties, n.id, n.x, n.y, n.turn, n.seen, n:Free, n:Taken, n.vector, m.id, m.copy, m.present, r.x, r.turn, r.seen, r.vector"
)

// oldValueMoments are when a peer changes the value: before the statement reads
// it, between that and the record of the dependency, or before the COMMIT. In
// the last two the value and the condition are right only while the statement
// reads them. A write-behind store reads as last committed and hands out what
// was there neither at BEGIN nor at the COMMIT; any other reads the value of
// BEGIN (TestValueOfAReachedNodeThatWasSetBackIsRefused has the exception).
var oldValueMoments = []oldValueMoment{
	{name: "before the statement", before: oldValueChange},
	{name: "at the record", record: oldValueChange},
	{name: "before the COMMIT", after: oldValueChange},
	{name: "back at the record", lastCommitted: true, seed: oldValueChange, before: oldValueRestore, record: oldValueChange},
	{name: "back before the COMMIT", lastCommitted: true, seed: oldValueChange, before: oldValueRestore, after: oldValueChange},
}

// oldValueMoment is what is committed before BEGIN, and by a peer after it. A peer
// that makes waited holds what it changed when the statement comes, and commits
// when the statement waits for it, or has ended without that.
type oldValueMoment struct {
	name                                string
	lastCommitted                       bool
	seed, before, waited, record, after string
}

// oldValueStores hands out databases with the graph of the forms, all of them in
// one store.
type oldValueStores struct {
	base  storage.Engine
	flush func(context.Context) error
	count int
}

func newOldValueStores(t *testing.T, writeBehind bool) *oldValueStores {
	t.Helper()
	if !writeBehind {
		return &oldValueStores{base: newTestMemoryEngine(t)}
	}
	base, err := testfixture.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(
		storage.BadgerOptions{DataDir: t.TempDir(), LowMemory: true, WriteBehind: true, WriteBehindInterval: time.Hour}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	return &oldValueStores{base: base, flush: base.FlushWriteBehind}
}

func (stores *oldValueStores) next(t *testing.T) (storage.Engine, *StorageExecutor) {
	t.Helper()
	stores.count++
	store := storage.NewNamespacedEngine(stores.base, "route"+strconv.Itoa(stores.count))
	setup := NewStorageExecutor(store)
	seedOldValues(t, setup)
	if stores.flush != nil {
		require.NoError(t, stores.flush(t.Context()))
	}
	return store, setup
}

// oldValueOutcome runs write in a transaction while a peer commits at the given
// moments, and says what the client was told.
type oldValueOutcome struct {
	applied []string
	rows    [][]any
	err     error
	// before is the committed state as the COMMIT found it, after as it left it.
	before, after [][]any
}

// oldValueParameters are a text for a procedure to run.
var oldValueParameters = map[string]any{"text": "CREATE (:OvC {copy:$x})"}

func runBesideAPeer(t *testing.T, stores *oldValueStores, write string, moment oldValueMoment) oldValueOutcome {
	t.Helper()
	store, setup := stores.next(t)
	var outcome oldValueOutcome
	if moment.seed != "" {
		_, err := setup.Execute(t.Context(), moment.seed, nil)
		require.NoError(t, err)
		outcome.applied = append(outcome.applied, moment.seed)
	}
	peer := func(statement string) {
		if statement == "" {
			return
		}
		// A peer that has to wait for an entity the statement holds gives up.
		patience, giveUp := context.WithCancel(t.Context())
		defer giveUp()
		defer storage.SetUniqueKeyLockWaitHookForTesting(giveUp)()
		switch _, err := setup.Execute(patience, statement, nil); {
		case err == nil:
			outcome.applied = append(outcome.applied, statement)
		case !errors.Is(err, context.Canceled):
			t.Errorf("the peer's %s: %v", statement, err)
		}
	}
	writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
	_, err := writer.Execute(t.Context(), "MATCH (k:OvK) RETURN k.id", nil)
	require.NoError(t, err)
	peer(moment.before)
	var recorded atomic.Bool
	defer storage.SetMutationSourceHookForTesting(func() {
		if recorded.CompareAndSwap(false, true) {
			peer(moment.record)
		}
	})()
	var result *ExecuteResult
	if moment.waited == "" {
		result, err = writer.Execute(t.Context(), write, oldValueParameters)
	} else {
		holder := beginTransactionForStaleWriteTest(t, t.Context(), store, "holder")
		_, err = holder.Execute(t.Context(), moment.waited, nil)
		require.NoError(t, err)
		waits, ended := make(chan struct{}, 64), make(chan struct{})
		defer storage.SetUniqueKeyLockWaitHookForTesting(func() { waits <- struct{}{} })()
		go func() {
			defer close(ended)
			result, err = writer.Execute(t.Context(), write, oldValueParameters)
		}()
		select {
		case <-waits:
		case <-ended:
		}
		_, held := holder.Execute(t.Context(), "COMMIT", nil)
		require.NoError(t, held)
		<-ended
		outcome.applied = append(outcome.applied, moment.waited)
	}
	if recorded.CompareAndSwap(false, true) {
		peer(moment.record)
	}
	peer(moment.after)
	state, stateErr := setup.Execute(t.Context(), oldValueState, nil)
	require.NoError(t, stateErr)
	outcome.before = state.Rows
	if err == nil {
		outcome.rows = result.Rows
		_, err = writer.Execute(t.Context(), "COMMIT", nil)
	}
	if err != nil {
		_, _ = writer.Execute(t.Context(), "ROLLBACK", nil)
	}
	outcome.err = err
	state, stateErr = setup.Execute(t.Context(), oldValueState, nil)
	require.NoError(t, stateErr)
	outcome.after = state.Rows
	return outcome
}

// requireAsAlone requires that an accepted statement returned and left what it
// does when it runs alone after the peer's commits, and a refused one nothing.
func (outcome oldValueOutcome) requireAsAlone(t *testing.T, stores *oldValueStores, write string) {
	t.Helper()
	if outcome.err != nil {
		require.ErrorIs(t, outcome.err, storage.ErrConflict)
		require.Equal(t, outcome.before, outcome.after, "a refused statement leaves nothing")
		return
	}
	_, alone := stores.next(t)
	for _, statement := range outcome.applied {
		_, err := alone.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	result, err := alone.Execute(t.Context(), write, oldValueParameters)
	require.NoError(t, err)
	state, err := alone.Execute(t.Context(), oldValueState, nil)
	require.NoError(t, err)
	require.Equal(t, state.Rows, outcome.after, "accepted with another result than alone, after %v", outcome.applied)
	require.Equal(t, result.Rows, outcome.rows, "returned something else than alone, after %v", outcome.applied)
}

// isAsBefore reports whether the statement did what it does before the peer's
// change, and that change came on top.
func (outcome oldValueOutcome) isAsBefore(t *testing.T, stores *oldValueStores, write string) bool {
	t.Helper()
	_, alone := stores.next(t)
	result, err := alone.Execute(t.Context(), write, oldValueParameters)
	require.NoError(t, err)
	for _, statement := range outcome.applied {
		_, err = alone.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	state, err := alone.Execute(t.Context(), oldValueState, nil)
	require.NoError(t, err)
	return reflect.DeepEqual(state.Rows, outcome.after) && reflect.DeepEqual(result.Rows, outcome.rows)
}

// A statement that waits for a node writes it when it has it. The condition that
// chose the row is not checked again then. A value it had copied is refused, and so
// are a DELETE and a statement that has written something else for the row before.
func TestWriteAfterAWaitForAnotherClient(t *testing.T) {
	const change = "MATCH (n:OvN {id:'n'}) SET n.x = 1, n.turn = 'closed' REMOVE n:Free"
	for _, tc := range []struct {
		write   string
		x       any
		refused bool
	}{
		{"MATCH (n:OvN {id:'n'}) WHERE n.x = 0 SET n.x = n.x + 10", int64(11), false},
		{"MATCH (n:OvN {id:'n', x:0}) SET n.x = n.x + 10", int64(11), false},
		{"MATCH (n:OvN {id:'n'}) WHERE n:Free SET n.x = n.x + 10", int64(11), false},
		{"MATCH (n:OvN {id:'n'}) WHERE n.x = 0 SET n.seen = 1", int64(1), false},
		{"MATCH (n:OvN {id:'n'}) WHERE n.x = 0 WITH n SET n.x = n.x + 10", int64(11), false},
		{"MATCH (n:OvN {id:'n'}) WHERE n.x = 0 REMOVE n.y", int64(1), false},
		{"MATCH (n:OvN {id:'n'}) SET n.x = n.x + 10", int64(11), false},
		{"MATCH (n:OvN {id:'n'}) SET n += {} WITH n WHERE n.x = 0 SET n.x = n.x + 10", int64(1), false},
		{"MATCH (n:OvN {id:'n'}) WITH n, n.x AS old SET n.x = old + 10", int64(1), true},
		{"MATCH (n:OvN {id:'n'}) WITH n, n.x AS old SET n.seen = 1 RETURN old", int64(1), true},
		{"MATCH (n:OvN {id:'n'}) WHERE n.x = 0 DETACH DELETE n", int64(1), true},
		{"MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = 0 SET m.copy = 0, n.seen = 1", int64(1), false},
		{"MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = 0 SET m.copy = 0 WITH n SET n.seen = 1", int64(1), true},
		{"MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) WHERE n.x = 0 FOREACH (i IN [1] | SET m.copy = 0) REMOVE n.y", int64(1), true},
		{"MATCH (n:OvN {id:'n', x:0}) CREATE (:OvC {copy:0}) SET n.seen = 1", int64(1), true},
		{"MATCH (n:OvN {id:'n'}) CREATE (:OvC {copy:0}) SET n.seen = 1", int64(1), false},
	} {
		for mode, name := range []string{"default", "write-behind"} {
			t.Run(tc.write+", "+name, func(t *testing.T) {
				outcome := runBesideAPeer(t, newOldValueStores(t, mode == 1), tc.write, oldValueMoment{waited: change})
				if tc.refused {
					require.ErrorIs(t, outcome.err, storage.ErrConflict)
				} else {
					require.NoError(t, outcome.err)
				}
				require.Equal(t, tc.x, outcome.after[0][5])
			})
		}
	}
}

// forEachOldValueSlice runs a slice of the routes for each storage mode and moment.
func forEachOldValueSlice(t *testing.T, moments []oldValueMoment, check func(t *testing.T, alone *oldValueStores, route oldValueRoute, outcome oldValueOutcome)) {
	for mode, name := range []string{"default", "write-behind"} {
		t.Run(name, func(t *testing.T) {
			for index, moment := range moments {
				if moment.lastCommitted && mode == 0 {
					continue
				}
				t.Run(moment.name, func(t *testing.T) {
					stores, alone := newOldValueStores(t, mode == 1), newOldValueStores(t, false)
					for _, route := range oldValueRoutes(mode*len(moments) + index) {
						t.Run(route.name, func(t *testing.T) {
							check(t, alone, route, runBesideAPeer(t, stores, route.write, moment))
						})
					}
				})
			}
		})
	}
}

// Whatever binding a statement reads a value through, whichever way that value
// leaves the statement and whenever a peer changes it, the statement does what
// it does alone, or it is refused.
func TestOldValueIsRefusedOnEveryRoute(t *testing.T) {
	forEachOldValueSlice(t, oldValueMoments, func(t *testing.T, alone *oldValueStores, route oldValueRoute, outcome oldValueOutcome) {
		outcome.requireAsAlone(t, alone, route.write)
	})
}

// The peer commits while the statement waits for the node or relationship that it
// is to write. A value that was read before that is refused as at any other moment.
// A condition that chose the row before the statement had to wait is not checked
// again: SET and REMOVE then write on what the peer committed, as Neo4j does.
func TestOldValueIsRefusedAfterAWait(t *testing.T) {
	waits := oldValueMoment{name: "while the statement waits", waited: oldValueChange}
	check := func(t *testing.T, alone *oldValueStores, route oldValueRoute, outcome oldValueOutcome) {
		if outcome.err != nil || !route.condition || !outcome.isAsBefore(t, alone, route.write) {
			outcome.requireAsAlone(t, alone, route.write)
		}
	}
	forEachOldValueSlice(t, []oldValueMoment{waits}, check)
	t.Run("every form", func(t *testing.T) {
		stores, alone := newOldValueStores(t, false), newOldValueStores(t, false)
		for _, form := range oldValueForms {
			t.Run(form.name, func(t *testing.T) {
				check(t, alone, oldValueFormRoute(form.name, form.write), runBesideAPeer(t, stores, form.write, waits))
			})
		}
	})
}

// An update stores the whole image that its clause holds. That can be an old one: a
// second copy of what the statement has locked through another one, or what a
// procedure was given. It is not stored over what another client has committed since,
// whatever the statement names.
func TestOldCopyIsNotStoredOverALaterCommit(t *testing.T) {
	const (
		node     = "MATCH (n:OvN {id:'n'}) "
		nodes    = "MATCH (n:OvN {id:'n'}) MATCH (k:OvN {id:'n'}) "
		held     = nodes + "WITH n, [k] AS ks SET n.turn = 1 WITH ks "
		edge     = "MATCH (:OvM {id:'n'})-[r:HAS]->() "
		edges    = edge + "MATCH (:OvM {id:'n'})-[k:HAS]->() "
		heldEdge = edges + "WITH r, [k] AS ks SET r.turn = 1 WITH ks "
	)
	for _, write := range []string{
		nodes + "SET n.turn = 1 WITH k SET k.y = 1",
		nodes + "SET n.turn = 1, k.y = 1",
		nodes + "SET n.turn = 1 WITH k REMOVE k.y",
		nodes + "SET n.turn = 1 WITH k MATCH (t:OvT {id:'t'}) MERGE (t)-[:MADE]->(k) ON CREATE SET k.y = 1",
		held + "WITH ks[0] AS one SET one.y = 1",
		held + "WITH ks[0] AS one SET one += {y:1}",
		held + "WITH ks[0] AS one SET one:Taken",
		held + "WITH ks[0] AS one REMOVE one:Free, one.none",
		held + "UNWIND ks AS one SET one.y = 1",
		held + "FOREACH (one IN ks | SET one.y = 1)",
		held + "CALL (ks) { UNWIND ks AS one SET one.y = 1 }",
		held + "CALL db.create.setNodeVectorProperty(ks[0], 'vector', [1.0, 2.0])",
		edges + "SET r.turn = 1 WITH k SET k.y = 1",
		heldEdge + "WITH ks[0] AS one SET one.y = 1",
		heldEdge + "WITH ks[0] AS one REMOVE one.y, one.none",
		heldEdge + "CALL db.create.setRelationshipVectorProperty(ks[0], 'vector', [1.0, 2.0])",
		// The node reaches the statement in two rows, each with an image of its own.
		"UNWIND [1, 2] AS i MATCH (:OvM {id:'n'})-[:OF]->(n:OvN) CALL (n, i) { SET n.turn = i }",
		"UNWIND [1, 2] AS i MATCH (:OvM {id:'n'})-[:OF]->(n:OvN) WITH collect(n) AS ns UNWIND ns AS one SET one.turn = 1",
		"UNWIND [1, 2] AS i MATCH (:OvM {id:'n'})-[:OF]->(n:OvN) WITH collect(n) AS ns FOREACH (one IN ns | SET one.turn = 1)",
		"UNWIND [1, 2] AS i MATCH (:OvM {id:'n'})-[r:HAS]->() CALL (r, i) { SET r.turn = i }",
		node + "CALL db.create.setNodeVectorProperty(n, 'vector', [1.0, 2.0])",
		node + "CALL db.create.setNodeVectorProperty(n, 'vector', [n.x, 1.0])",
		"MATCH (n:OvN {id:'n', x:0}) CALL db.create.setNodeVectorProperty(n, 'vector', [1.0, 2.0])",
		node + "WITH last(split(elementId(n), ':')) AS id, n.x AS old CALL db.create.setNodeVectorProperty(id, 'vector', [old, 1.0]) RETURN count(*) AS c",
		edge + "CALL db.create.setRelationshipVectorProperty(r, 'vector', [1.0, 2.0])",
		edge + "CALL db.create.setRelationshipVectorProperty(r, 'vector', [r.x, 1.0])",
		"MATCH (:OvM {id:'n'})-[r:HAS {x:0}]->() CALL db.create.setRelationshipVectorProperty(r, 'vector', [1.0, 2.0])",
	} {
		t.Run(write, func(t *testing.T) {
			for mode, name := range []string{"default", "write-behind"} {
				stores, alone := newOldValueStores(t, mode == 1), newOldValueStores(t, false)
				for _, moment := range append([]oldValueMoment{
					{name: "while the statement waits", waited: oldValueChange},
					{name: "another change while the statement waits", waited: oldValueUnrelated},
					{name: "another change before the statement", before: oldValueUnrelated},
					{name: "another change before the COMMIT", after: oldValueUnrelated},
				}, oldValueMoments...) {
					if !moment.lastCommitted || mode == 1 {
						t.Run(name+", "+moment.name, func(t *testing.T) {
							runBesideAPeer(t, stores, write, moment).requireAsAlone(t, alone, write)
						})
					}
				}
			}
		})
	}
}

// The same routes beside a peer that changes something else on the same nodes
// and relationships: none is refused (N152-1076).
func TestUnrelatedChangeIsAcceptedOnEveryRoute(t *testing.T) {
	forEachOldValueSlice(t, []oldValueMoment{
		{name: "before the statement", before: oldValueUnrelated},
		{name: "at the record", record: oldValueUnrelated},
		{name: "before the COMMIT", after: oldValueUnrelated},
	}, func(t *testing.T, alone *oldValueStores, route oldValueRoute, outcome oldValueOutcome) {
		if !route.whole {
			require.NoError(t, outcome.err, "nothing the statement names has changed")
		}
		outcome.requireAsAlone(t, alone, route.write)
	})
}

// What a statement reaches from a node its transaction has locked it reads as
// last committed. A value that another client sets back before the statement
// records it, or before the COMMIT, is still one that was there neither at BEGIN
// nor at the COMMIT.
func TestValueOfAReachedNodeThatWasSetBackIsRefused(t *testing.T) {
	const locked = "MATCH (m:OvM {id:'n'}) SET m.turn = 1 WITH m "
	for _, write := range []string{
		locked + "MATCH (m)-[:OF]->(n:OvN) CREATE (:OvC {copy:n.x})",
		locked + "MATCH (m)-[:OF]->(n:OvN {x:1}) CREATE (:OvC {copy:0})",
		locked + "MATCH (m)-[:OF]->(n) WHERE NOT n:Free CREATE (:OvC {copy:0})",
		locked + "MATCH (m)-[r:HAS]->() CREATE (:OvC {copy:r.x})",
		locked + "MATCH (m)-[:OF]->(n:OvN) WITH sum(n.x) AS v CREATE (:OvC {copy:v})",
	} {
		for _, moment := range []oldValueMoment{
			{name: "at the record", before: oldValueChange, record: oldValueRestore},
			{name: "before the COMMIT", before: oldValueChange, after: oldValueRestore},
			{name: "another change", before: oldValueUnrelated, after: "MATCH (:OvM {id:'n'})-[r]->(b) SET r.seen = 0, b.seen = 0"},
		} {
			t.Run(write+", "+moment.name, func(t *testing.T) {
				outcome := runBesideAPeer(t, newOldValueStores(t, false), write, moment)
				require.Len(t, outcome.applied, 2)
				if moment.name == "another change" {
					require.NoError(t, outcome.err)
					return
				}
				require.ErrorIs(t, outcome.err, storage.ErrConflict)
			})
		}
	}
}

// A job is taken out of a queue by deleting it, and a procedure is called on its
// own: both rest on what the statement read, and on nothing else of it. An
// entity that a procedure's text or number stands beside is no node of the
// procedure's.
func TestDeletionsAndCallsRestOnWhatTheyRead(t *testing.T) {
	for _, write := range []string{
		"MATCH (n:OvN {id:'n'}) WITH n, n.x AS old DETACH DELETE n RETURN old",
		"MATCH (n:OvN {id:'n'}) WITH n, n.x AS old DETACH DELETE n RETURN sum(old) AS v",
		"MATCH (:OvM {id:'n'})-[r:HAS]->() WITH r, r.x AS old DELETE r RETURN old",
		"MATCH (:OvM {id:'n'})-[r:HAS]->(k) WITH r, k, r.x AS old DETACH DELETE k RETURN old",
		"MATCH (n:OvN {id:'n'}) WITH n, n.x AS old REMOVE n.y RETURN old",
		"CALL db.create.setNodeVectorProperty(head(COLLECT { MATCH (t:OvT {id:'t'}) RETURN t }), 'copy', [head(COLLECT { MATCH (n:OvN) RETURN n.x }), 1.0])",
		"CALL apoc.cypher.doIt('CREATE (:OvC {copy:$x})', {x:head(COLLECT { MATCH (n:OvN) RETURN n.x })}) YIELD value RETURN value",
		"CALL apoc.cypher.run($text, {x:head(COLLECT { MATCH (n:OvN) RETURN n.x })})",
		"MATCH (n:OvN {id:'n'}) CALL apoc.cypher.run($text, {x:n.x}) YIELD value RETURN count(value) AS c",
		"MATCH p = (:OvM {id:'n'})-[:OF]->(:OvN) MATCH (t:OvT {id:'t'}) SET t += {copy:nodes(p)[1].x}",
		"MATCH (n:OvN {id:'n'}) WITH n AS m CALL db.labels() YIELD label WITH m, count(label) AS c CREATE (:OvC {copy:m.x})",
		"MATCH (n:OvN {id:'n'}) WITH collect(n) AS ns CALL db.labels() YIELD label WITH ns, count(label) AS c CREATE (:OvC {copy:ns[0].x})",
	} {
		t.Run(write, func(t *testing.T) {
			for _, moment := range []oldValueMoment{
				{name: "before the statement", before: oldValueChange},
				{name: "before the COMMIT", after: oldValueChange},
			} {
				// A peer cannot change what the statement holds by now.
				if outcome := runBesideAPeer(t, newOldValueStores(t, false), write, moment); len(outcome.applied) != 0 {
					require.ErrorIs(t, outcome.err, storage.ErrConflict, moment.name)
					require.Equal(t, outcome.before, outcome.after, moment.name)
				}
			}
			for _, moment := range []oldValueMoment{
				{name: "another change before the statement", before: oldValueUnrelated},
				{name: "another change before the COMMIT", after: oldValueUnrelated},
			} {
				if !strings.Contains(write, "DETACH DELETE") {
					// That deletes the relationship too, which the peer has changed.
					require.NoError(t, runBesideAPeer(t, newOldValueStores(t, false), write, moment).err, moment.name)
				}
			}
		})
	}
}

// ORDER BY and LIMIT take a row because of its key. When that of the row they took
// has changed, the write is refused, whatever the key was read of and whether or
// not the row still has it. A subquery that answers an expression of a statement that
// writes reads relationships as they are now: it takes the row by the new key.
func TestRowChosenByAnOldSortKeyIsRefused(t *testing.T) {
	for _, write := range []string{
		"MATCH (j:Job) WITH j ORDER BY j.rank LIMIT 1 CREATE (:OvC {copy:j.id})",
		"MATCH (:Queue)-[r:HOLDS]->(j:Job) WITH j ORDER BY r.rank LIMIT 1 CREATE (:OvC {copy:j.id})",
		"MATCH (:Queue)-[r:HOLDS]->(j:Job) WITH j, r.rank AS rank ORDER BY rank LIMIT 1 SET j.taken = 1",
		"MATCH (:Queue)-[r:HOLDS]->(j:Job) WITH *, r.rank AS rank WITH * ORDER BY rank LIMIT 1 SET j.taken = 1",
		"MATCH (:Queue)-[r:HOLDS]->(j:Job) WITH j ORDER BY r.rank DESC SKIP 1 DETACH DELETE j",
		"MATCH (:Queue)-[r:HOLDS]->(j:Job) WITH j, min(r.rank) AS rank ORDER BY rank LIMIT 1 SET j.taken = 1",
		"CALL { MATCH (:Queue)-[r:HOLDS]->(j:Job) RETURN j ORDER BY r.rank LIMIT 1 } SET j.taken = 1",
		"MATCH (q:Queue) WITH COLLECT { MATCH (q)-[r:HOLDS]->(j:Job) RETURN j.id ORDER BY r.rank LIMIT 1 } AS ids CREATE (:OvC {copy:ids[0]})",
	} {
		for _, moment := range []struct {
			change        string
			late, refused bool
		}{
			{"SET r.rank = 9, j.rank = 9", false, true},
			{"SET r.rank = 9, j.rank = 9", true, true},
			{"SET r.seen = 1", false, false},
			{"SET r.seen = 1", true, false},
		} {
			now := strings.Contains(write, "COLLECT") && !moment.late
			t.Run(write+", "+moment.change+", late "+strconv.FormatBool(moment.late), func(t *testing.T) {
				store, setup := newMergeRaceStore(t)
				_, err := setup.Execute(t.Context(), "CREATE (q:Queue)-[:HOLDS {rank:1}]->(:Job {id:'first', rank:1}), (q)-[:HOLDS {rank:5}]->(:Job {id:'second', rank:5})", nil)
				require.NoError(t, err)
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				_, err = writer.Execute(t.Context(), "MATCH (q:Queue) RETURN count(q)", nil)
				require.NoError(t, err)
				peer := func() {
					patience, giveUp := context.WithCancel(t.Context())
					defer giveUp()
					defer storage.SetUniqueKeyLockWaitHookForTesting(giveUp)()
					// The job itself can be held by now; the relationship is not.
					if _, err := setup.Execute(patience, "MATCH (:Queue)-[r:HOLDS]->(j:Job {id:'first'}) "+moment.change, nil); err != nil {
						change, _, _ := strings.Cut(moment.change, ",")
						_, err = setup.Execute(t.Context(), "MATCH (:Queue)-[r:HOLDS]->(:Job {id:'first'}) "+change, nil)
						require.NoError(t, err)
					}
				}
				if !moment.late {
					peer()
				}
				_, err = writer.Execute(t.Context(), write, nil)
				require.NoError(t, err)
				if moment.late {
					peer()
				}
				if _, err = writer.Execute(t.Context(), "COMMIT", nil); now {
					require.NoError(t, err)
					stored, err := setup.Execute(t.Context(), "MATCH (c:OvC) RETURN c.copy", nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{map[bool]string{true: "second", false: "first"}[moment.refused]}}, stored.Rows)
				} else if moment.refused {
					require.ErrorIs(t, err, storage.ErrConflict)
				} else if !strings.Contains(write, "DELETE") {
					require.NoError(t, err)
				}
			})
		}
	}
}

// A relationship that another client deletes and creates again is another one. One
// that it lets MERGE make again is the same: what the write rests on is true again.
func TestRelationshipThatMergeMakesAgainIsTheSame(t *testing.T) {
	const pair = "MATCH (m:OvM {id:'n'}), (t:OvT {id:'t'}) "
	for again, refused := range map[string]bool{pair + "MERGE (m)-[:LINK]->(t)": false, pair + "CREATE (m)-[:LINK]->(t)": true} {
		t.Run(again, func(t *testing.T) {
			store, setup := newOldValueStores(t, false).next(t)
			_, err := setup.Execute(t.Context(), pair+"MERGE (m)-[:LINK]->(t)", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err = writer.Execute(t.Context(), "MATCH (:OvM)-[r:LINK]->() CREATE (:OvC {copy:type(r)})", nil)
			require.NoError(t, err)
			for _, statement := range []string{"MATCH ()-[r:LINK]->() DELETE r", again} {
				_, err = setup.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
			}
			if _, err = writer.Execute(t.Context(), "COMMIT", nil); refused {
				require.ErrorIs(t, err, storage.ErrConflict)
				return
			}
			require.NoError(t, err)
		})
	}
}

// A search returns a node because of what it holds, and the statement does not
// say what that is: any change of the node refuses the write, whether or not the
// statement uses it.
func TestNodeThatASearchReturnedCountsAsAWhole(t *testing.T) {
	const search = "CALL db.index.fulltext.queryNodes('words', 'alpha') YIELD node"
	for _, write := range []string{
		search + " CREATE (:OvC {copy:1})",
		search + ", score WITH score CREATE (:OvC {copy:1})",
		"MATCH (m:OvM {id:'n'}) " + search + " AS found SET m.copy = 1",
	} {
		for change, refused := range map[string]bool{
			"MATCH (n:OvN) SET n.text = 'beta'": true,
			"MATCH (k:OvK) SET k.text = 'beta'": false,
		} {
			t.Run(write+", "+change, func(t *testing.T) {
				store, setup := newOldValueStores(t, false).next(t)
				for _, statement := range []string{
					"MATCH (n:OvN) SET n.text = 'alpha'",
					"CREATE FULLTEXT INDEX words FOR (n:OvN) ON EACH [n.text]",
					"CALL db.awaitIndexes(30)",
				} {
					_, err := setup.Execute(t.Context(), statement, nil)
					require.NoError(t, err, statement)
				}
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				result, err := writer.Execute(t.Context(), write, nil)
				require.NoError(t, err)
				require.Positive(t, result.Stats.NodesCreated+result.Stats.PropertiesSet)
				_, err = setup.Execute(t.Context(), change, nil)
				require.NoError(t, err)
				if _, err = writer.Execute(t.Context(), "COMMIT", nil); refused {
					require.ErrorIs(t, err, storage.ErrConflict)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

// The names that the anonymous elements of a pattern get while a statement that
// writes runs are none of the statement's, whatever that calls its own.
func TestAnonymousElementsTakeNoNameOfTheStatement(t *testing.T) {
	name := patternElementPrefix + "0"
	for _, query := range []string{
		"MATCH (%[1]s:OvN {id:'n'})<-[:OF]-(m) RETURN %[1]s.x",
		"MATCH (m)-[%[1]s:HAS]->() RETURN %[1]s.x",
		"MATCH (%[1]s:OvN {id:'n'})<-[:OF]-(m) CREATE (c:OvC {copy:%[1]s.x}) RETURN c.copy",
		"MATCH (%[1]s:OvN {id:'n'}) MATCH (m)-[:HAS]->() CREATE (c:OvC {copy:%[1]s.x}) RETURN c.copy",
		"MATCH (m)-[%[1]s:HAS]->() CREATE (c:OvC {copy:%[1]s.x}) RETURN c.copy",
		"MATCH (m)-[r:HAS]->() WITH r.x AS %[1]s OPTIONAL MATCH (m)-[:HAS]->() CREATE (c:OvC {copy:%[1]s}) RETURN c.copy",
		"MATCH (m:OvM) WITH m, 6 AS %[1]s, 7 AS %[1]s_0 WHERE EXISTS { (m)-[:HAS]->() } CREATE (c:OvC {copy:%[1]s - 6}) RETURN c.copy",
	} {
		t.Run(query, func(t *testing.T) {
			_, exec := newOldValueStores(t, false).next(t)
			result, err := exec.Execute(t.Context(), strings.ReplaceAll(query, "%[1]s", name), nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, result.Rows)
		})
	}
}

// A write-behind store hands out the image that another client's statement made.
// That the statement had read it under its own lock says nothing here: what is
// read of it is recorded like anything else.
func TestReadOfANodeAnotherClientJustWroteIsRecorded(t *testing.T) {
	for change, conflict := range map[string]bool{"SET n.y = 8": true, "SET n.seen = 1": false} {
		t.Run(change, func(t *testing.T) {
			store, setup := newOldValueStores(t, true).next(t)
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			for _, step := range []struct {
				by        *StorageExecutor
				statement string
			}{
				{writer, "MATCH (k:OvK) RETURN k.id"},
				{setup, "MATCH (n:OvN {id:'n'}) SET n.x = 6 WITH n MATCH (again:OvN {id:'n'}) SET again.x = 7"},
				{writer, "MATCH (n:OvN {id:'n'}) WHERE n.y IS NULL CREATE (:OvC {copy:0})"},
				{setup, "MATCH (n:OvN {id:'n'}) " + change},
			} {
				_, err := step.by.Execute(t.Context(), step.statement, nil)
				require.NoError(t, err, step.statement)
			}
			_, err := writer.Execute(t.Context(), "COMMIT", nil)
			if conflict {
				require.ErrorIs(t, err, storage.ErrConflict)
				return
			}
			require.NoError(t, err)
		})
	}
}

// oldRelationshipBindings are the ways a statement finds a relationship without
// a condition on it, with a name and without one.
var oldRelationshipBindings = []struct{ name, match, value, names string }{
	{"named, dropped", "MATCH (m:OvM {id:'n'})-[r:HAS]->() WITH m", "[0][0]", "m"},
	{"named", "MATCH (m:OvM {id:'n'})-[r:HAS]->()", "[0][0]", "m"},
	{"no variable", "MATCH (m:OvM {id:'n'})-[:HAS]->()", "[0][0]", "m"},
	{"no variable, from its end", "MATCH (m:OvK {id:'n'})<-[:HAS]-()", "[0][0]", "m"},
	{"no variable, any direction", "MATCH (m:OvM {id:'n'})-[:HAS]-()", "[0][0]", "m"},
	{"no variable, no type", "MATCH (m:OvM {id:'n'})-[]->(:OvK)", "[0][0]", "m"},
	{"arrow", "MATCH (m:OvM {id:'n'})-->(:OvK)", "[0][0]", "m"},
	{"arrow, any direction", "MATCH (m:OvM {id:'n'})--(:OvK)", "[0][0]", "m"},
	{"list", "MATCH (m:OvM {id:'n'})-[:HAS*1..2]->()", "[0][0]", "m"},
	{"list, named, dropped", "MATCH (m:OvM {id:'n'})-[rs:HAS*1..2]->() WITH m", "[0][0]", "m"},
	{"quantified", "MATCH (m:OvM {id:'n'})-[:HAS]->{1,2}(:OvK)", "[0][0]", "m"},
	{"quantified arrow", "MATCH (m:OvM {id:'n'})-->{1,2}(:OvK)", "[0][0]", "m"},
	{"quantified path", "MATCH (m:OvM {id:'n'}) (()-[:HAS]->()){1,2} (:OvK)", "[0][0]", "m"},
	{"path, dropped", "MATCH p = (m:OvM {id:'n'})-[:HAS]->() WITH m", "[0][0]", "m"},
	{"shortest path", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MATCH p = shortestPath((m)-[:HAS*]->(k)) WITH m", "[0][0]", "m"},
	{"selected path", "MATCH ANY SHORTEST (m:OvM {id:'n'})-[:HAS]->+(:OvK) WITH m", "[0][0]", "m"},
	{"product", "MATCH (m:OvM {id:'n'}), (:OvM {id:'n'})-[:HAS]->()", "[0][0]", "m"},
	{"behind another", "MATCH (:OvN)<-[:OF]-(m:OvM {id:'n'})-[:HAS]->(:OvK)", "[0][0]", "m"},
	{"unwound row", "UNWIND ['n', 'none'] AS id MATCH (m:OvM {id:id})-[:HAS]->()", "[0][0]", "m"},
	{"optional", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[:HAS]->(k)", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k"},
	{"optional arrow", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-->(k:OvK)", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k"},
	{"optional list", "MATCH (m:OvM {id:'n'}) OPTIONAL MATCH (m)-[:HAS*1..2]->(k)", "CASE WHEN k IS NULL THEN 1 ELSE 0 END", "k"},
	{"EXISTS", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { (m)-[:HAS]->() }", "[0][0]", "m"},
	{"EXISTS with a MATCH", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { MATCH (m)-[:HAS]->(k:OvK) WHERE k.id = 'n' }", "[0][0]", "m"},
	{"EXISTS that finds its start", "MATCH (o:OvN {id:'n'}) WHERE EXISTS { MATCH (:OvM {id:'n'})-[:HAS]->() }", "[0][0]", "o"},
	{"EXISTS of a list", "MATCH (m:OvM {id:'n'}) WHERE EXISTS { (m)-[:HAS*1..2]->() }", "[0][0]", "m"},
	{"COUNT", "MATCH (m:OvM {id:'n'}) WITH COUNT { (m)-[:HAS]->() } AS c", "c - 1", "c"},
	{"COLLECT", "MATCH (m:OvM {id:'n'}) WITH COLLECT { MATCH (m)-[:HAS]->(k) RETURN k.id } AS ids", "size(ids) - 1", "ids"},
	{"pattern predicate", "MATCH (m:OvM {id:'n'}) WHERE (m)-[:HAS]->()", "[0][0]", "m"},
	{"pattern predicate, arrow", "MATCH (m:OvM {id:'n'}) WHERE (m)-->(:OvK)", "[0][0]", "m"},
	{"pattern predicate, from its end", "MATCH (m:OvK {id:'n'}) WHERE (m)<-[:HAS]-()", "[0][0]", "m"},
	{"pattern predicate between two nodes", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) WHERE (m)-[:HAS]->(k)", "[0][0]", "m"},
	{"pattern predicate of a list", "MATCH (m:OvM {id:'n'}) WHERE (m)-[:HAS*1..2]->()", "[0][0]", "m"},
	{"pattern comprehension", "MATCH (m:OvM {id:'n'}) WITH [(m)-[:HAS]->(k) | k.id] AS ids", "size(ids) - 1", "ids"},
	{"pattern comprehension of a list", "MATCH (m:OvM {id:'n'}) WITH [(m)-[:HAS*1..2]->(k) | k.id] AS ids", "size(ids) - 1", "ids"},
	{"CALL", "MATCH (m:OvM {id:'n'}) CALL (m) { MATCH (m)-[:HAS]->() RETURN count(*) AS c }", "c - 1", "c"},
	{"MERGE that finds it", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (m)-[:HAS]->(k) WITH m", "[0][0]", "m"},
}

// A peer deletes a relationship that a statement found, or deletes it and
// creates another one like it. A name makes no difference: the statement does
// what it does alone, or it is refused. A change of its properties, which no
// such statement reads, refuses none.
func TestDeletedRelationshipIsNoticedOnEveryRoute(t *testing.T) {
	const (
		deleted = "MATCH (:OvM {id:'n'})-[r:HAS]->() DELETE r"
		again   = "MATCH (m:OvM {id:'n'})-[r:HAS]->(k) DELETE r CREATE (m)-[:HAS {x:0}]->(k)"
	)
	ways := slices.Concat(oldValueRoutesToAWrite, oldValueWrites)
	for mode, name := range []string{"default", "write-behind"} {
		t.Run(name, func(t *testing.T) {
			for index, moment := range []oldValueMoment{
				{name: "deleted before the statement", before: deleted},
				{name: "deleted at the record", record: deleted},
				{name: "deleted before the COMMIT", after: deleted},
				{name: "created again before the statement", before: again},
				{name: "created again before the COMMIT", after: again},
				{name: "another change before the statement", before: oldValueUnrelated},
				{name: "another change before the COMMIT", after: oldValueUnrelated},
			} {
				t.Run(moment.name, func(t *testing.T) {
					stores, alone := newOldValueStores(t, mode == 1), newOldValueStores(t, false)
					for at, binding := range oldRelationshipBindings {
						for route, way := range ways {
							if (at+route+5*index+3*mode)%min(oldValueRouteShare, len(ways)) != 0 {
								continue
							}
							write := binding.match + " " + strings.NewReplacer("%[1]s", binding.value, "%[2]s", binding.names).Replace(way.tail)
							t.Run(binding.name+", "+way.name, func(t *testing.T) {
								outcome := runBesideAPeer(t, stores, write, moment)
								if strings.HasPrefix(moment.name, "another change") {
									require.NoError(t, outcome.err)
								}
								outcome.requireAsAlone(t, alone, write)
							})
						}
					}
				})
			}
		})
	}
}
