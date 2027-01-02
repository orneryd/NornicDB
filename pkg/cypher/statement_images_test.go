package cypher

import (
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// oneEntityForms hold one node, or with %[1]s and %[2]s a relationship, in several
// values, change it through one of them, and read or write it through another. An
// entity is one value: each has to show and to keep what the others did. rows are what
// the statement returns, and turn, y and z what the entity has afterwards.
var oneEntityForms = []struct {
	name, write string
	rows        string
	turn, y, z  any
}{
	{"two names, each written", "%[1]s SET n.turn = 1 WITH n, k SET k.y = 1 RETURN n.turn, n.y, k.turn, k.y", "[[1 1 1 1]]", 1, 1, 5},
	{"two names in two SET", "%[1]s SET n.turn = 1 SET k.y = 1 RETURN n.y, k.turn", "[[1 1]]", 1, 1, 5},
	{"two names in one SET", "%[1]s SET n.turn = 1, k.y = 1 RETURN n.y, k.turn", "[[1 1]]", 1, 1, 5},
	{"two names in one SET, three assignments", "%[1]s SET n.turn = 1, k.y = 1, n.turn = n.y + 1 RETURN k.turn", "[[2]]", 2, 1, 5},
	{"two names, the second reads the first", "%[1]s SET n.turn = 1, k.y = k.turn + 1 RETURN n.y", "[[2]]", 1, 2, 5},
	{"two names, only read", "%[1]s SET n.turn = 1 RETURN k.turn", "[[1]]", 1, nil, 5},
	{"two names, another node reads it", "%[1]s MATCH (m:M) SET n.turn = 1, m.copy = k.turn RETURN m.copy", "[[1]]", 1, nil, 5},
	{"two names, a map", "%[1]s SET n += {turn: 1} WITH n, k SET k += {y: 1} RETURN n.y, k.turn", "[[1 1]]", 1, 1, 5},
	{"two names, all properties replaced", "%[1]s SET n = {id: 'n', turn: 1} WITH n, k SET k.y = 1 RETURN n.y, k.z", "[[1 <nil>]]", 1, 1, nil},
	{"two names, REMOVE", "%[1]s SET n.turn = 1 WITH n, k REMOVE k.z RETURN n.z, k.turn", "[[<nil> 1]]", 1, nil, nil},
	{"two names in one REMOVE", "%[1]s SET n.turn = 1, n.y = 1 WITH n, k REMOVE n.y, k.z RETURN n.z, k.y", "[[<nil> <nil>]]", 1, nil, nil},
	{"value kept before", "%[1]s WITH n, k, k.z AS old SET n.z = 7 RETURN old, k.z", "[[5 7]]", nil, nil, 7},
	{"element of a list", "%[1]s WITH n, [k] AS ks SET n.turn = 1 WITH n, ks[0] AS one SET one.y = 1 RETURN n.y, one.turn", "[[1 1]]", 1, 1, 5},
	{"element of a list, read by the next SET", "%[1]s WITH n, [k] AS ks SET n.turn = 1 SET n.y = ks[0].turn RETURN ks[0].y", "[[1]]", 1, 1, 5},
	// All values of neighbouring assignments to one name are read before the first is made (#907).
	{"element of a list, read by the next assignment to the same name", "%[1]s WITH n, [k] AS ks SET n.turn = 1, n.y = ks[0].turn RETURN ks[0].y", "[[<nil>]]", 1, nil, 5},
	{"unwound list", "%[1]s WITH n, [k] AS ks SET n.turn = 1 WITH n, ks UNWIND ks AS one SET one.y = 1 RETURN n.y, ks[0].turn", "[[1 1]]", 1, 1, 5},
	{"both in one list", "%[1]s WITH [n, k] AS ns UNWIND ns AS one SET one.turn = coalesce(one.turn, 0) + 1 RETURN one.turn", "[[2] [2]]", 2, nil, 5},
	{"entry of a map", "%[1]s WITH n, {k: k} AS e SET n.turn = 1 WITH n, e, e.k AS one SET one.y = 1 RETURN n.y, e.k.turn", "[[1 1]]", 1, 1, 5},
	{"FOREACH over a list", "%[1]s WITH n, [k] AS ks SET n.turn = 1 FOREACH (one IN ks | SET one.y = 1) RETURN n.y, ks[0].turn", "[[1 1]]", 1, 1, 5},
	{"FOREACH over both", "%[1]s FOREACH (one IN [n, k] | SET one.turn = coalesce(one.turn, 0) + 1) RETURN n.turn, k.turn", "[[2 2]]", 2, nil, 5},
	{"CALL over a list", "%[1]s WITH n, [k] AS ks SET n.turn = 1 WITH n, ks CALL (ks) { UNWIND ks AS one SET one.y = 1 } RETURN n.y, ks[0].turn", "[[1 1]]", 1, 1, 5},
	{"CALL that finds it again", "%[1]s CALL { %[2]s SET j.turn = 1 RETURN count(*) AS c } SET n.y = 1 RETURN n.turn, k.y", "[[1 1]]", 1, 1, 5},
	{"statement of a procedure", "%[1]s CALL apoc.cypher.doIt(\"%[2]s SET j.turn = 1 RETURN 1 AS one\", {}) YIELD value SET n.y = 1 RETURN n.turn, k.y", "[[1 1]]", 1, 1, 5},
	{"COLLECT", "%[1]s WITH n, COLLECT { %[2]s RETURN j } AS js SET n.turn = 1 WITH n, js[0] AS one SET one.y = 1 RETURN n.y, one.turn", "[[1 1]]", 1, 1, 5},
	{"two rows, SET", "UNWIND [1, 2] AS i %[2]s SET j.turn = coalesce(j.turn, 0) + 1 RETURN j.turn", "[[2] [2]]", 2, nil, 5},
	{"two rows, CALL for each", "UNWIND [1, 2] AS i %[2]s CALL (j) { SET j.turn = coalesce(j.turn, 0) + 1 } RETURN j.turn", "[[2] [2]]", 2, nil, 5},
	{"two rows, FOREACH for each", "UNWIND [1, 2] AS i %[2]s FOREACH (x IN [i] | SET j.turn = coalesce(j.turn, 0) + 1) RETURN j.turn", "[[2] [2]]", 2, nil, 5},
	{"two rows in a list", "UNWIND [1, 2] AS i %[2]s WITH collect(j) AS js UNWIND js AS one SET one.turn = coalesce(one.turn, 0) + 1 RETURN one.turn", "[[2] [2]]", 2, nil, 5},
	{"two rows in a list, FOREACH", "UNWIND [1, 2] AS i %[2]s WITH collect(j) AS js FOREACH (one IN js | SET one.turn = coalesce(one.turn, 0) + 1) RETURN js[1].turn", "[[2]]", 2, nil, 5},
	{"two rows, another write between", "UNWIND [1, 2] AS i %[2]s MERGE (q:Q {k: i}) ON CREATE SET j.turn = coalesce(j.turn, 0) + 1 RETURN j.turn", "[[2] [2]]", 2, nil, 5},
	{"two rows, a CALL that returns it", "UNWIND [1, 2] AS i %[2]s CALL (j) { SET j.turn = coalesce(j.turn, 0) + 1 RETURN j AS one } RETURN one.turn", "[[2] [2]]", 2, nil, 5},
}

// oneNodeForms are those that only a node has.
var oneNodeForms = []struct {
	name, write string
	rows        string
	turn, y, z  any
}{
	{"label", "%[1]s SET n:Y WITH n, k SET k.y = 1 RETURN n.y, k:Y", "[[1 true]]", nil, 1, 5},
	{"label in the same SET", "%[1]s SET n:Y, n.turn = CASE WHEN k:Y THEN 1 ELSE 0 END RETURN k.turn", "[[1]]", 1, nil, 5},
	{"rows of a traversal", "MATCH (o:O)-[:TO]->(j:N) CALL (j) { SET j.turn = coalesce(j.turn, 0) + 1 } RETURN j.turn", "[[2] [2]]", 2, nil, 5},
	{"node of a path", "MATCH p = (:O {i: 1})-[:TO]->(:N) %[1]s SET n.turn = 1 RETURN nodes(p)[1].turn", "[[1]]", 1, nil, 5},
	{"node of a path, written", "MATCH p = (:O {i: 1})-[:TO]->(:N) %[1]s SET n.turn = 1 WITH n, nodes(p)[1] AS one SET one.y = 1 RETURN n.y", "[[1]]", 1, 1, 5},
	{"end of a relationship", "%[1]s MATCH ()-[t:TO]->(:N) WITH n, t LIMIT 1 WITH n, endNode(t) AS one SET n.turn = 1 WITH n, one SET one.y = 1 RETURN n.y, one.turn", "[[1 1]]", 1, 1, 5},
	{"pattern comprehension", "%[1]s WITH n, [(:O {i: 1})-[:TO]->(j) | j] AS js SET n.turn = 1 WITH n, js[0] AS one SET one.y = 1 RETURN n.y, one.turn", "[[1 1]]", 1, 1, 5},
	{"MERGE that finds it", "MATCH (n:N {id: 'n'}) MERGE (k:N {id: 'n'}) ON MATCH SET k.turn = 1 SET n.y = 1 RETURN n.turn, k.y", "[[1 1]]", 1, 1, 5},
	{"MERGE that finds it in two rows", "UNWIND [1, 2] AS i MERGE (k:N {id: 'n'}) ON MATCH SET k.turn = coalesce(k.turn, 0) + 1 RETURN k.turn", "[[2] [2]]", 2, nil, 5},
	{"vector through a list", "%[1]s WITH n, [k] AS ks SET n.turn = 1 WITH n, ks CALL db.create.setNodeVectorProperty(ks[0], 'v', [1.0]) SET n.y = 1 RETURN n.v", "[[[1]]]", 1, 1, 5},
	{"vector in two rows", "UNWIND [1, 2] AS i %[2]s CALL db.create.setNodeVectorProperty(j, 'v', [i]) SET j.turn = i WITH j LIMIT 1 RETURN j.v", "[[[2]]]", 2, nil, 5},
	{"vector in two rows, each shows its own", "MATCH (o:O)-[:TO]->(j:N) WITH o.i AS i, j ORDER BY i CALL db.create.setNodeVectorProperty(j, 'v', [i]) RETURN j.v", "[[[1]] [[2]]]", nil, nil, 5},
	{"vector in two rows of one image", "UNWIND [1, 2] AS i %[2]s CALL db.create.setNodeVectorProperty(j, 'v', [i]) RETURN j.v", "[[[1]] [[2]]]", nil, nil, 5},
	{"vector by the ID", "%[1]s SET n.turn = 1 WITH n, k, last(split(elementId(k), ':')) AS id CALL db.create.setNodeVectorProperty(id, 'v', [1.0]) SET n.y = 1 RETURN n.v, k.v", "[[[1] [1]]]", 1, 1, 5},
	{"vector in two rows, changed after it", "MATCH (o:O)-[:TO]->(j:N) WITH o.i AS i, j ORDER BY i CALL db.create.setNodeVectorProperty(j, 'v', [i]) MATCH (k:N) SET k.turn = 1 RETURN j.turn, k.v", "[[1 [2]] [1 [2]]]", 1, nil, 5},
	{"WITH EMBEDDING", "%[1]s SET n.turn = 1, k.y = 1 WITH EMBEDDING RETURN n.y, k.turn", "[[1 1]]", 1, 1, 5},
	{"WITH EMBEDDING in a CALL, written after it", "%[1]s CALL { %[2]s SET j.turn = 1 WITH EMBEDDING RETURN count(*) AS c } SET n.y = 1 RETURN n.turn, k.y", "[[1 1]]", 1, 1, 5},
	{"made and found", "CREATE (c:C {id: 1}) WITH c MATCH (k:C {id: 1}) SET k.y = 1, c.turn = 1 WITH c, k WHERE c.y = 1 AND k.turn = 1 RETURN count(*)", "[[1]]", nil, nil, 5},
	{"merged and found", "MERGE (c:C {id: 1}) WITH c MATCH (k:C {id: 1}) SET k.y = 1 WITH c, k SET c.turn = 1 WITH c, k WHERE c.y = 1 AND k.turn = 1 RETURN count(*)", "[[1]]", nil, nil, 5},
	{"relationship deleted and made again", "MATCH (a:N)-[t:R]->(b) DELETE t MERGE (a)-[s:R {x: 0}]->(b) RETURN s.z", "[[<nil>]]", nil, nil, 5},
}

func TestEveryValueOfAnEntityHasOneState(t *testing.T) {
	const (
		node         = "MATCH (n:N {id: 'n'}) MATCH (k:N {id: 'n'})"
		relationship = "MATCH ()-[n:R]->() MATCH ()-[k:R]->()"
	)
	for _, kind := range []struct{ name, two, one, read string }{
		{"node", node, "MATCH (j:N {id: 'n'})", "MATCH (n:N {id: 'n'}) RETURN n.x, n.turn, n.y, n.z"},
		{"relationship", relationship, "MATCH ()-[j:R]->()", "MATCH ()-[n:R]->() RETURN n.x, n.turn, n.y, n.z"},
	} {
		forms := oneEntityForms
		if kind.name == "node" {
			forms = append(forms[:len(forms):len(forms)], oneNodeForms...)
		}
		for _, form := range forms {
			t.Run(kind.name+", "+form.name, func(t *testing.T) {
				write := strings.NewReplacer("%[1]s", kind.two, "%[2]s", kind.one).Replace(form.write)
				for _, moment := range []string{"alone", "in a transaction", "another client has changed it", "another client changes it while the statement waits"} {
					store, setup := newMergeRaceStore(t)
					run := func(exec *StorageExecutor, statement string) [][]any {
						result, err := exec.Execute(t.Context(), statement, nil)
						require.NoError(t, err, "%s: %s", moment, statement)
						return result.Rows
					}
					run(setup, "CREATE (n:N {id: 'n', x: 0, z: 5})-[:R {x: 0, z: 5}]->(:M), (:O {i: 1})-[:TO]->(n), (:O {i: 2})-[:TO]->(n)")
					change := strings.Replace(kind.one, "MATCH", "MATCH", 1) + " SET j.x = 1"
					x := any(int64(0))
					if form.z == nil && strings.Contains(write, "SET n = {") {
						x = nil
					}
					writer := setup
					if moment != "alone" {
						writer = beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
					}
					if strings.Contains(write, "WITH EMBEDDING") {
						writer.SetEmbedder(fixedBenchmarkQueryEmbedder{vec: []float32{1, 0, 0}})
					}
					if moment != "alone" {
						run(writer, "MATCH (m:M) RETURN m.copy")
					}
					var got [][]any
					switch moment {
					case "another client has changed it":
						run(setup, change)
						got = run(writer, write)
					case "another client changes it while the statement waits":
						holder := beginTransactionForStaleWriteTest(t, t.Context(), store, "holder")
						run(holder, change)
						waits, ended := make(chan struct{}, 64), make(chan struct{})
						restore := storage.SetUniqueKeyLockWaitHookForTesting(func() { waits <- struct{}{} })
						var err error
						var result *ExecuteResult
						go func() {
							defer close(ended)
							result, err = writer.Execute(t.Context(), write, nil)
						}()
						select {
						case <-waits:
						case <-ended:
						}
						_, commit := holder.Execute(t.Context(), "COMMIT", nil)
						restore()
						require.NoError(t, commit)
						<-ended
						require.NoError(t, err, moment)
						got = result.Rows
					default:
						got = run(writer, write)
					}
					if moment != "alone" {
						_, err := writer.Execute(t.Context(), "COMMIT", nil)
						if strings.HasPrefix(moment, "another client") {
							if x != nil {
								x = int64(1)
							}
							if err != nil {
								// A pattern names x, or the entity was read whole.
								require.ErrorIs(t, err, storage.ErrConflict)
								require.True(t, refusedBesideAnotherChange(form.name), "refused without need")
								continue
							}
						} else {
							require.NoError(t, err, moment)
						}
					}
					require.Equal(t, form.rows, fmt.Sprint(got), "%s returned", moment)
					require.Equal(t, fmt.Sprint([][]any{{x, form.turn, form.y, form.z}}), fmt.Sprint(run(setup, kind.read)), "%s left", moment)
				}
			})
		}
	}
}

// refusedBesideAnotherChange are the forms that read x or the whole entity.
func refusedBesideAnotherChange(name string) bool {
	return name == "relationship deleted and made again" || name == "statement of a procedure"
}

// The owner keeps no image alive, hands on the complete one, and carries a change to
// those that a row cannot share.
func TestStatementImagesKeepNothingAlive(t *testing.T) {
	images := &statementImages{}
	here, there := &imageHolder{}, &imageHolder{}
	image := func(id string) *storage.Node {
		return &storage.Node{ID: storage.NodeID(id), Properties: map[string]any{"x": int64(0)}}
	}
	first, second, listed := image("n"), image("n"), image("n")
	kept, again := images.holdNode(first, here, true)
	require.Same(t, first, kept)
	require.False(t, again)
	kept, again = images.holdNode(second, here, true)
	require.Same(t, first, kept, "a row shares the image")
	require.False(t, again, "of the same clause")
	kept, again = images.holdNode(second, there, true)
	require.Same(t, first, kept)
	require.True(t, again, "of another clause")
	kept, _ = images.holdNode(listed, here, false)
	require.Same(t, listed, kept, "a list keeps its own")

	first.Properties = map[string]any{"x": int64(1)}
	images.changedNode(first)
	require.Equal(t, int64(1), listed.Properties["x"])
	require.Equal(t, int64(0), second.Properties["x"], "no row holds this one")

	later := image("n")
	later.UpdatedAt = time.Now()
	kept, _ = images.holdNode(later, there, true)
	require.Same(t, later, kept, "a later one is no copy of the first")
	runtime.KeepAlive(first)
	runtime.KeepAlive(listed)

	for index := range 5 * imagesBeforeSweep {
		images.holdNode(image(fmt.Sprint("passing ", index)), here, true)
		if index%1024 == 0 {
			runtime.GC()
		}
	}
	require.Less(t, len(images.nodes.of), 3*imagesBeforeSweep, "images that nothing holds are forgotten")
}

// A row shares a cut image that has all that its own has. One entity at the end of many
// rows does not make the statement keep an image, or a pointer to one, for each of them.
func TestCutImagesOfOneNodeDoNotGrowWithTheRows(t *testing.T) {
	images, by := &statementImages{}, &imageHolder{}
	cut := func(names ...string) *storage.Node {
		node := &storage.Node{ID: "hub", Labels: []string{"Hub"}, Properties: map[string]any{"id": int64(1), "name": "hub", "text": "long"}}
		node.KeepProperties(names)
		return node
	}
	first := cut("id", "name")
	kept, _ := images.holdNode(first, by, true)
	require.Same(t, first, kept)
	for _, names := range [][]string{{"id", "name"}, {"name"}, {"id", "missing"}, {}} {
		kept, _ = images.holdNode(cut(names...), by, true)
		require.Same(t, first, kept, "%v", names)
	}
	other := cut("text")
	kept, _ = images.holdNode(other, by, true)
	require.Same(t, other, kept, "nobody else has the text")

	const rows = 100_000
	for row := range rows {
		images.holdNode(cut("text"), by, true)
		if row%1024 == 0 {
			runtime.GC()
		}
	}
	require.Less(t, len(images.nodes.of["hub"].more), 8192)
	require.Less(t, cap(images.nodes.of["hub"].fresh), 8192)

	// One that is given to hold again and again, as under several names, is kept once.
	images.changedNode(first)
	for range rows {
		images.holdNode(other, by, false)
	}
	require.Less(t, len(images.nodes.of["hub"].fresh), 2)

	whole := &storage.Node{ID: "hub", Labels: []string{"Hub"}, Properties: map[string]any{"id": int64(1), "name": "hub", "text": "long"}}
	whole.DeclareWhole()
	kept, _ = images.holdNode(whole, by, true)
	require.Same(t, whole, kept, "a cut image never stands in the place of a whole one")
	kept, _ = images.holdNode(cut("text"), by, true)
	require.Same(t, whole, kept)
	runtime.KeepAlive(first)
	runtime.KeepAlive(other)
}

// A row carries the parameters of its statement, and the lists that the statement has
// made. They are not looked through again for each row: ten times the rows look through
// about ten times the values.
func TestValuesLookedThroughGrowWithTheRows(t *testing.T) {
	const rows = "UNWIND $rows AS row MATCH (n:P {id: row.id}) "
	const nodes = "MATCH (n:P) WHERE n.id < $size WITH collect(n) AS ns UNWIND ns AS one MATCH (m:P {id: one.id}) "
	const same = "UNWIND range(1, $size) AS i MATCH (n:P {id: 0}) "
	const paths = "UNWIND range(1, $size) AS i MATCH p = (n:P {id: 0})-[r:R]->(:Q) "
	_, exec := newMergeRaceStore(t)
	for _, statement := range []string{
		"CREATE CONSTRAINT FOR (n:P) REQUIRE n.id IS UNIQUE", "CREATE CONSTRAINT FOR (n:Q) REQUIRE n.id IS UNIQUE",
		"UNWIND range(0, 999) AS i CREATE (:P {id: i, x: 0})-[:R {x: 0}]->(:Q {id: i})",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	for _, write := range []string{
		rows + "SET n.x = row.x",
		rows + "MATCH (q:Q {id: row.id}) MERGE (n)-[r:R]->(q) SET r.x = row.x",
		rows + "CALL (n, row) { SET n.x = row.x }",
		rows + "CALL (n, row) { MATCH (q:Q {id: row.id}) SET n.x = row.x, q.x = row.x }",
		rows + "FOREACH (i IN [1] | SET n.x = row.x)",
		rows + "WITH n, row WHERE n.id >= 0 SET n.x = row.x",
		rows + "WITH n, row ORDER BY row.id LIMIT 1000 SET n.x = row.x",
		rows + "WITH collect(n) AS ns UNWIND ns AS one SET one.x = 1",
		rows + "WITH collect({node: n, x: row.x}) AS ns UNWIND ns AS one WITH one.node AS m, one.x AS x SET m.x = x",
		nodes + "SET m.x = size(ns)",
		nodes + "WITH m, ns WHERE m.id >= 0 SET m.x = size(ns)",
		nodes + "CALL (m, ns) { MATCH (q:Q {id: m.id}) SET m.x = size(ns), q.x = 1 }",
		nodes + "CALL db.create.setNodeVectorProperty(m, 'v', [1.0]) WITH m, ns SET m.x = size(ns)",
		// All rows hold one node or relationship, each in a value of its own.
		same + "SET n.x = i",
		same + "SET n = {id: 0, x: i}",
		same + "SET n.y = i REMOVE n.y",
		same + "WITH i, n, [n] AS ls SET n.x = i RETURN count(ls[0].x)",
		same + "WITH i, n, {a: n} AS m SET n.x = i RETURN count(m.a.x)",
		same + "WITH i, n, COLLECT { MATCH (k:P {id: 0}) RETURN k } AS ls SET n.x = i RETURN count(ls[0].x)",
		same + "CALL (n, i) { SET n.x = i }",
		same + "CALL (n, i) { MATCH (k:P {id: 0}) SET k.x = i }",
		same + "FOREACH (j IN [n] | SET j.x = i)",
		same + "MATCH (k:P {id: 0}) SET n.x = i, k.y = i",
		same + "CALL db.create.setNodeVectorProperty(n, 'v', [i]) RETURN count(n.v)",
		same + "CALL db.create.setNodeVectorProperty(n, 'v', [i]) SET n.x = i",
		same + "CALL db.create.setNodeVectorProperty(n, 'v', [i]) WITH n, i SET n.x = i SET n.y = i",
		same + "CALL db.create.setNodeVectorProperty(n, 'v', [i]) CALL (n, i) { SET n.x = i }",
		same + "CALL db.create.setNodeVectorProperty(n, 'v', [i]) CALL db.create.setNodeVectorProperty(n, 'w', [i]) SET n.x = i",
		same + "WITH i, n, [n] AS ls CALL db.create.setNodeVectorProperty(n, 'v', [i]) SET n.x = i RETURN count(ls[0].x)",
		same + "WITH i, n, {a: [n]} AS m CALL db.create.setNodeVectorProperty(n, 'v', [i]) SET n.x = i RETURN count(m.a[0].x)",
		paths + "SET n.x = i RETURN count(nodes(p)[0].x)",
		paths + "SET r.x = i RETURN count(relationships(p)[0].x)",
		paths + "CALL db.create.setNodeVectorProperty(n, 'v', [i]) SET n.x = i RETURN count(nodes(p)[0].x)",
		paths + "CALL db.create.setRelationshipVectorProperty(r, 'v', [i]) SET r.x = i RETURN count(relationships(p)[0].x)",
		nodes + "MATCH (q:Q {id: one.id}) MERGE (m)-[r:R]->(q) SET r.x = size(ns)",
	} {
		t.Run(write, func(t *testing.T) {
			looked := func(size int) int64 {
				list := make([]any, size)
				for index := range list {
					list[index] = map[string]any{"id": int64(index), "x": int64(index)}
				}
				var count atomic.Int64
				valuesLookedThrough.Store(&count)
				defer valuesLookedThrough.Store(nil)
				_, err := exec.Execute(t.Context(), write, map[string]any{"rows": list, "size": int64(size)})
				require.NoError(t, err)
				return count.Load()
			}
			hundred, thousand := looked(100), looked(1000)
			if !strings.HasPrefix(write, same) {
				require.NotZero(t, hundred)
			}
			require.LessOrEqual(t, thousand, 12*max(hundred, 1), "values looked through for 100 rows %d, for 1,000 rows %d", hundred, thousand)
		})
	}
}
