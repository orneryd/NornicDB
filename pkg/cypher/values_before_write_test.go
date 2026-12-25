package cypher

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// valuesBeforeAWrite are statements whose rows Neo4j answers the same.
var valuesBeforeAWrite = []struct {
	name, write, rows string
}{
	// A map made of a node or relationship is a value of its own, whichever way.
	{"maps of a node, SET", "MATCH (n:N) WITH n, n.x AS old, properties(n) AS all, n{.*} AS star, n{.x} AS one, {x: n.x} AS made SET n.x = 7 RETURN old, all.x, star.x, one.x, made.x, n.x", "[[5 5 5 5 5 7]]"},
	{"maps of a node, two assignments", "MATCH (n:N) WITH n, properties(n) AS all SET n.x = 7, n.y = 8 RETURN all.x, all.y, n.x, n.y", "[[5 0 7 8]]"},
	{"maps of a node, SET +=", "MATCH (n:N) WITH n, properties(n) AS all SET n += {x: 7} RETURN all.x, n.x", "[[5 7]]"},
	{"maps of a node, SET =", "MATCH (n:N) WITH n, properties(n) AS all SET n = {x: 7} RETURN all.x, all.y, n.x, n.y", "[[5 0 7 <nil>]]"},
	{"maps of a node, REMOVE", "MATCH (n:N) WITH n, properties(n) AS all REMOVE n.x RETURN all.x, n.x", "[[5 <nil>]]"},
	{"maps of a node, FOREACH", "MATCH (n:N) WITH n, properties(n) AS all FOREACH (i IN [7, 8] | SET n.x = i) RETURN all.x, n.x", "[[5 8]]"},
	{"maps of a node, MERGE", "MATCH (n:N) WITH n, properties(n) AS all MERGE (m:N {y: 0}) ON MATCH SET m.x = 7 RETURN all.x, n.x", "[[5 7]]"},
	{"maps of a node, vector", "MATCH (n:N) WITH n, properties(n) AS all CALL db.create.setNodeVectorProperty(n, 'x', [7]) RETURN all.x, n.x", "[[5 [7]]]"},
	{"maps in a list", "MATCH (n:N) WITH n, collect(properties(n)) AS all SET n.x = 7 RETURN all[0].x, n.x", "[[5 7]]"},
	{"maps made between writes", "MATCH (n:N) SET n.x = 6 WITH n, properties(n) AS all SET n.x = 7 RETURN all.x, n.x", "[[6 7]]"},
	{"maps of a relationship, SET", "MATCH ()-[r:R]->() WITH r, properties(r) AS all, r{.*} AS star SET r.x = 7 RETURN all.x, star.x, r.x", "[[5 5 7]]"},
	{"maps of a relationship, REMOVE", "MATCH ()-[r:R]->() WITH r, properties(r) AS all REMOVE r.x RETURN all.x, r.x", "[[5 <nil>]]"},
	{"labels", "MATCH (n:N) WITH n, labels(n) AS all SET n:Y REMOVE n:N RETURN all, labels(n)", "[[[N] [Y]]]"},
	// A row shows an entity as its own call has left it, wherever it holds it.
	{"rows, name", "UNWIND [1, 2] AS i MATCH (n:N) CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN i, n.v", "[[1 [1]] [2 [2]]]"},
	{"rows, list", "UNWIND [1, 2] AS i MATCH (n:N) WITH i, n, [n] AS ls CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN i, n.v, ls[0].v", "[[1 [1] [1]] [2 [2] [2]]]"},
	{"rows, list only", "UNWIND [1, 2] AS i MATCH (n:N) WITH i, [n] AS ls CALL db.create.setNodeVectorProperty(ls[0], 'v', [i]) RETURN i, ls[0].v", "[[1 [1]] [2 [2]]]"},
	{"rows, map", "UNWIND [1, 2] AS i MATCH (n:N) WITH i, n, {a: n} AS m CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN i, n.v, m.a.v", "[[1 [1] [1]] [2 [2] [2]]]"},
	{"rows, list in a map", "UNWIND [1, 2] AS i MATCH (n:N) WITH i, n, {a: [n]} AS m CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN i, m.a[0].v", "[[1 [1]] [2 [2]]]"},
	{"rows, path", "UNWIND [1, 2] AS i MATCH p = (n:N)-[:R]->() CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN i, n.v, nodes(p)[0].v", "[[1 [1] [1]] [2 [2] [2]]]"},
	{"rows, relationship of a path", "UNWIND [1, 2] AS i MATCH p = (:N)-[r:R]->() CALL db.create.setRelationshipVectorProperty(r, 'v', [i]) RETURN i, r.v, relationships(p)[0].v", "[[1 [1] [1]] [2 [2] [2]]]"},
	{"rows, relationship in a list", "UNWIND [1, 2] AS i MATCH (:N)-[r:R]->() WITH i, r, [r] AS ls CALL db.create.setRelationshipVectorProperty(r, 'v', [i]) RETURN i, ls[0].v", "[[1 [1]] [2 [2]]]"},
	{"rows, three", "UNWIND [1, 2, 3] AS i MATCH (n:N) WITH i, n, [n] AS ls CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN i, n.v, ls[0].v", "[[1 [1] [1]] [2 [2] [2]] [3 [3] [3]]]"},
	{"rows, another node in the list", "UNWIND [1, 2] AS i MATCH (n:N)-[:R]->(m) WITH i, n, [m, n] AS ls CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN i, ls[0].v, ls[1].v", "[[1 <nil> [1]] [2 <nil> [2]]]"},
	{"rows, changed after all calls", "UNWIND [1, 2] AS i MATCH (n:N) WITH i, n, [n] AS ls CALL db.create.setNodeVectorProperty(n, 'v', [i]) WITH collect({i: i, ls: ls}) AS rows MATCH (k:N) SET k.y = 9 RETURN rows[0].ls[0].y, rows[1].ls[0].y", "[[9 9]]"},
}

func TestValuesMadeBeforeAWriteStay(t *testing.T) {
	for _, form := range valuesBeforeAWrite {
		for _, transaction := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, transaction %t", form.name, transaction), func(t *testing.T) {
				store, setup := newMergeRaceStore(t)
				_, err := setup.Execute(t.Context(), "CREATE (:N {x: 5, y: 0})-[:R {x: 5, y: 0}]->(:M)", nil)
				require.NoError(t, err)
				exec := setup
				if transaction {
					exec = beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				}
				got, err := exec.Execute(t.Context(), form.write, nil)
				require.NoError(t, err)
				require.Equal(t, form.rows, fmt.Sprint(got.Rows))
				if transaction {
					_, err = exec.Execute(t.Context(), "COMMIT", nil)
					require.NoError(t, err)
				}
			})
		}
	}
}
