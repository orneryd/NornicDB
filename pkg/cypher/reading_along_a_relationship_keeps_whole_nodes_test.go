package cypher

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const peopleWhoKnow = "CREATE (a:Person {id: 1, name: 'Ann', city: 'Riga'}), (b:Person {id: 2, name: 'Bob', city: 'Oslo'}), (c:Person {id: 3, name: 'Cid', city: 'Rome'}), " +
	"(a)-[:KNOWS {since: 11, how: 'work'}]->(b), (b)-[:KNOWS {since: 12, how: 'home'}]->(c), (c)-[:KNOWS {since: 13, how: 'club'}]->(a)"

// clientsWhoWrite are the ways in which a client runs a statement that writes, and the
// settings that change how its reads are answered: decay reads a whole node and then cuts
// it, and an index reads no more than its key.
var clientsWhoWrite = func() (clients []clientWhoWrites) {
	for _, client := range []clientWhoWrites{
		{name: "statement alone"},
		{name: "open transaction", open: true},
		{name: "asynchronous writes", writeBehind: true},
		{name: "asynchronous writes, open transaction", writeBehind: true, open: true},
		{name: "user with rights", rights: true},
		{name: "user with rights, open transaction", rights: true, open: true},
	} {
		for _, client.decay = range []bool{false, true} {
			for _, client.indexed = range []bool{false, true} {
				clients = append(clients, client)
			}
		}
	}
	return clients
}()

type clientWhoWrites struct {
	name                                      string
	writeBehind, rights, open, decay, indexed bool
}

func (client clientWhoWrites) String() string {
	return fmt.Sprintf("%s, decay %v, indexed %v", client.name, client.decay, client.indexed)
}

// readsOfPeople are readings that need no more than one property of a person or a
// relationship, and what they return.
var readsOfPeople = []struct {
	read string
	want int
}{
	{"MATCH (:Person)-[:KNOWS]->(f:Person) RETURN count(f.id) AS c", 3},
	{"MATCH (:Person)-[:KNOWS]->(:Person)-[:KNOWS]->(f:Person) RETURN count(f.id) AS c", 3},
	{"MATCH (:Person)-[:KNOWS*1..2]->(f:Person) RETURN count(f.id) AS c", 6},
	{"MATCH (:Person)-[:KNOWS]-(f:Person) WHERE f.id > 0 RETURN count(*) AS c", 6},
	{"MATCH (f:Person)<-[r:KNOWS]-() RETURN count(r) AS c", 3},
	{"MATCH (f:Person)<-[r:KNOWS]-() RETURN sum(r.since) AS c", 36},
	{"MATCH (f:Person) RETURN count(f.id) AS c", 3},
	{"MATCH (f:Person) WHERE f.id = 2 RETURN count(f.id) AS c", 1},
	{"MATCH (f:Person {id: 2}) RETURN f.id AS c", 2},
	{"MATCH (f:Person) WHERE f.id IN [1, 2, 3] RETURN count(f.id) AS c", 3},
	{"MATCH (f:Person) WHERE f.id > 1 RETURN count(f.id) AS c", 2},
	{"MATCH (f:Person) WHERE f.city = 'Oslo' AND f.id = 2 RETURN count(f.city) AS c", 1},
	{"MATCH (f) WHERE f.id > 1 RETURN count(f.id) AS c", 2},
	{"MATCH (f:Person {id: 2}) WITH id(f) AS i MATCH (g) WHERE id(g) = i RETURN count(g.id) AS c", 1},
	{"MATCH (f:Person {id: 2}) WITH elementId(f) AS i MATCH (g) WHERE elementId(g) = i RETURN count(g.id) AS c", 1},
	{"MATCH ()-[r:KNOWS {since: 12}]->() RETURN count(r.since) AS c", 1},
}

const (
	storedPeople = "MATCH (p:Person) RETURN p.id, p.name, p.city, p.seen, p:Seen ORDER BY p.id"
	storedLinks  = "MATCH ()-[r:KNOWS]->() RETURN r.since, r.how, r.seen ORDER BY r.since"
)

// A statement that writes holds one image of each entity. One that reads a node or a
// relationship takes out of it what its clauses do not name. Such a cut image was held as
// the whole one: SET stored it, and what nobody had named was gone. No statement here
// touches the name or the city of a person, or since and how of a relationship (N152-1502).
func TestReadingAPartKeepsWholeNodesAndRelationships(t *testing.T) {
	const (
		all    = "MATCH (p:Person) SET p.seen = "
		people = "[[1 Ann Riga %[1]v false] [2 Bob Oslo %[1]v false] [3 Cid Rome %[1]v false]]"
		links  = "[[11 work %[1]v] [12 home %[1]v] [13 club %[1]v]]"
	)
	nobody := fmt.Sprintf(links, nil)
	type form struct{ statement, people, links string }
	var forms []form
	for _, read := range readsOfPeople {
		seen := fmt.Sprintf(people, read.want)
		forms = append(forms,
			form{"CALL { " + read.read + " } " + all + "c", seen, nobody},
			form{"CALL { " + read.read + " } MATCH ()-[r:KNOWS]->(p) SET r.seen = c, p.seen = c", seen, fmt.Sprintf(links, read.want)},
		)
	}
	read, three := readsOfPeople[0].read, fmt.Sprintf(people, 3)
	forms = append(forms,
		form{"CALL { " + read + " } MATCH (p:Person) SET p += {seen: c}", three, nobody},
		form{"CALL { " + read + " } MATCH (p:Person) SET p:Seen", "[[1 Ann Riga <nil> true] [2 Bob Oslo <nil> true] [3 Cid Rome <nil> true]]", nobody},
		form{"CALL { " + read + " } MATCH (p:Person) FOREACH (one IN [c] | SET p.seen = one)", three, nobody},
		form{"CALL { " + read + " } MERGE (p:Person {id: 2}) ON MATCH SET p.seen = c", "[[1 Ann Riga <nil> false] [2 Bob Oslo 3 false] [3 Cid Rome <nil> false]]", nobody},
		form{"CALL { " + read + " } CALL (c) { " + all + "c } RETURN c", three, nobody},
		form{"CALL { " + read + " } MATCH ()-[r:KNOWS]->() SET r.seen = c WITH startNode(r) AS p, c SET p.seen = c", three, fmt.Sprintf(links, 3)},
		form{"CALL { MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b, a.name AS n } SET b.seen = n", "[[1 Ann Riga Cid false] [2 Bob Oslo Ann false] [3 Cid Rome Bob false]]", nobody},
		form{"CALL apoc.cypher.run('" + read + "', {}) YIELD value " + all + "value.c", three, nobody},
		form{"WITH COUNT { MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.id > 0 RETURN a } AS c " + all + "c", three, nobody},
		form{"WITH COLLECT { MATCH (:Person)-[:KNOWS]->(f:Person) RETURN f.id } AS c " + all + "size(c)", three, nobody},
		form{"OPTIONAL MATCH (l:Log) WITH l WHERE EXISTS { MATCH (:Person)-[:KNOWS]->(f:Person) WHERE f.id = 2 } " + all + "1", fmt.Sprintf(people, 1), nobody},
	)
	for _, client := range clientsWhoWrite {
		run := client.runner(t)
		for _, form := range forms {
			t.Run(client.String()+", "+form.statement, func(t *testing.T) {
				run(t, "MATCH (n) DETACH DELETE n")
				run(t, peopleWhoKnow)
				run(t, form.statement)
				require.Equal(t, form.people, fmt.Sprint(run(t, storedPeople)))
				require.Equal(t, form.links, fmt.Sprint(run(t, storedLinks)))
			})
		}
	}
}

// A statement that has written reads what is stored, whatever it has read before, also when
// one node stands at both ends of the pattern and each end is asked for something else.
func TestStatementThatHasWrittenReadsWholeNodes(t *testing.T) {
	reads := []struct{ read, want string }{
		{"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.id ORDER BY b.id", "[[Cid 1] [Ann 2] [Bob 3]]"},
		{"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN count(a.name), sum(b.id)", "[[3 6]]"},
		{"MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN a.name, b.city, c.id ORDER BY c.id", "[[Bob Rome 1] [Cid Riga 2] [Ann Oslo 3]]"},
		{"MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a.name AS n, b MATCH (b)-[r:KNOWS]->(c) RETURN n, r.how, c.city ORDER BY n", "[[Ann home Rome] [Bob club Riga] [Cid work Oslo]]"},
	}
	for _, read := range readsOfPeople {
		reads = append(reads, struct{ read, want string }{"CALL { " + read.read + " } MATCH (p:Person)-[r:KNOWS]->() RETURN p.name, p.city, r.how, c ORDER BY p.name", fmt.Sprintf("[[Ann Riga work %[1]d] [Bob Oslo home %[1]d] [Cid Rome club %[1]d]]", read.want)})
	}
	for _, client := range clientsWhoWrite {
		run := client.runner(t)
		for _, write := range []string{"CREATE (:Log) WITH 1 AS one ", "MATCH (p:Person {id: 2}) SET p.seen = 1 WITH 1 AS one ", "MERGE (l:Log {id: 1}) WITH 1 AS one "} {
			for _, form := range reads {
				t.Run(client.String()+", "+write+form.read, func(t *testing.T) {
					run(t, "MATCH (n) DETACH DELETE n")
					run(t, peopleWhoKnow)
					require.Equal(t, form.want, fmt.Sprint(run(t, write+form.read)))
				})
			}
		}
	}
}

// runner runs statements as the client does. In an open transaction each is asked for in one
// of its own, which ends with it.
func (client clientWhoWrites) runner(t *testing.T) func(t *testing.T, statement string) [][]any {
	t.Helper()
	store, exec := f4CurrentStore(t, client.writeBehind)
	storage.UnwrapEngine(store).(*storage.BadgerEngine).SetDecayEnabled(client.decay)
	ctx := t.Context()
	setup := []string{}
	if client.indexed {
		setup = append(setup, "CREATE INDEX people FOR (p:Person) ON (p.id)", "CREATE INDEX places FOR (p:Person) ON (p.city, p.id)", "CREATE INDEX since FOR ()-[r:KNOWS]-() ON (r.since)")
	}
	if client.rights {
		// A right of its own lets a user make new names.
		setup = append(setup, "CREATE (:Known:Person:Log:Seen {id: 0, name: '', city: '', seen: 0})-[:KNOWS {since: 0, how: '', seen: 0}]->(:Known)", "MATCH (n:Known) DETACH DELETE n")
	}
	for _, statement := range setup {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	if client.rights {
		exec, ctx = NewStorageExecutor(store), rightsContext(t, ctx)
	}
	return func(t *testing.T, statement string) [][]any {
		t.Helper()
		execute := func(text string) *ExecuteResult {
			result, err := exec.Execute(ctx, text, nil)
			if err != nil && client.open {
				_, _ = exec.Execute(ctx, "ROLLBACK", nil)
			}
			require.NoError(t, err, text)
			return result
		}
		if !client.open {
			return execute(statement).Rows
		}
		execute("BEGIN")
		rows := execute(statement).Rows
		execute("COMMIT")
		return rows
	}
}

// A user who may not read the city of a person reads and writes as anybody else, and the
// city stays stored.
func TestReadingAPartKeepsWhatTheUserMayNotRead(t *testing.T) {
	store, setup := newRightsStore(t)
	for _, statement := range []string{"CREATE (:Known:Person {id: 0, name: '', city: '', seen: 0})-[:KNOWS {since: 0, how: ''}]->(:Known)", "MATCH (n:Known) DETACH DELETE n", peopleWhoKnow} {
		_, err := setup.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	ctx := rightsContext(t, t.Context(), auth.FineGrainedEntitlement{ID: "no-city", Action: "graph.node.property.read", Deny: true,
		Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"city"}}})
	user := NewStorageExecutor(store)
	_, err := user.Execute(ctx, "CALL { MATCH (:Person)-[:KNOWS]->(f:Person) RETURN count(f.id) AS c } MATCH (p:Person) SET p.seen = c", nil)
	require.NoError(t, err)
	result, err := user.Execute(ctx, "MATCH (p:Person) RETURN p.name, p.city, p.seen ORDER BY p.name", nil)
	require.NoError(t, err)
	require.Equal(t, "[[Ann <nil> 3] [Bob <nil> 3] [Cid <nil> 3]]", fmt.Sprint(result.Rows))
	result, err = setup.Execute(t.Context(), "MATCH (p:Person) RETURN p.name, p.city, p.seen ORDER BY p.name", nil)
	require.NoError(t, err)
	require.Equal(t, "[[Ann Riga 3] [Bob Oslo 3] [Cid Rome 3]]", fmt.Sprint(result.Rows))
}

// A procedure leaves out of a relationship what decay hides. Whoever writes what it has
// found writes the whole one, and what is hidden stays stored.
func TestWritingARelationshipThatAProcedureFoundKeepsWhatDecayHides(t *testing.T) {
	const (
		words   = "CALL db.index.fulltext.queryRelationships('links', 'bridge') YIELD relationship AS r "
		vectors = "CALL db.index.vector.queryRelationships('vectors', 1, [1.0, 0.0]) YIELD relationship AS r "
	)
	for _, statement := range []string{
		words + "SET r.seen = 1",
		words + "SET r += {seen: 1}",
		words + "REMOVE r.none SET r.seen = 1",
		words + "WITH r AS found MATCH (:Doc)-[r:LINK]->() SET r.seen = 1",
		vectors + "SET r.seen = 1",
		vectors + "WITH r AS found MATCH (:Doc)-[r:LINK]->() SET r.seen = 1",
	} {
		t.Run(statement, func(t *testing.T) {
			store, exec := storeThatHidesASummary(t)
			_, err := exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			stored, err := store.GetEdge(t.Context(), "r")
			require.NoError(t, err)
			require.Equal(t, map[string]any{"title": "bridge", "summary": "hidden", "vector": []float64{1, 0}, "seen": int64(1)}, stored.Properties)
			result, err := exec.Execute(t.Context(), "MATCH ()-[r:LINK]->() RETURN r.summary, r.seen", nil)
			require.NoError(t, err)
			require.Equal(t, "[[<nil> 1]]", fmt.Sprint(result.Rows), "decay still hides it")
			_, err = exec.Execute(t.Context(), words+"DELETE r DELETE r", nil)
			require.NoError(t, err, "what is deleted already has nothing to lose")
			_, err = store.GetEdge(t.Context(), "r")
			require.ErrorIs(t, err, storage.ErrNotFound)
		})
	}
}

// An endpoint is read without the metadata of its embedding, also with all properties. A
// later reading in the statement still sees that the node has one.
func TestReadingAPartKeepsTheEmbedding(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Person"}, Properties: map[string]any{"id": string(id)},
			ChunkEmbeddings: [][]float32{{1, 0, 0}}, EmbedMeta: map[string]any{"has_embedding": true, "embedding_dimensions": 3}})
		require.NoError(t, err)
	}
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "KNOWS"}))
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	result, err := exec.Execute(t.Context(), "CREATE (:Log) WITH 1 AS one MATCH (a:Person)-[:KNOWS]->(b:Person) WITH count(a.id) + count(b.id) AS c MATCH (p:Person) RETURN p.id, p.has_embedding ORDER BY p.id", nil)
	require.NoError(t, err)
	require.Equal(t, "[[a true] [b true]]", fmt.Sprint(result.Rows))
	for _, id := range []storage.NodeID{"a", "b"} {
		node, err := store.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, [][]float32{{1, 0, 0}}, node.ChunkEmbeddings)
		require.Equal(t, map[string]any{"id": string(id)}, node.Properties)
	}
}

// hideSummaries makes decay hide the summary of every :Source and LINK that is some seconds old.
func hideSummaries(t *testing.T, engine *storage.BadgerEngine) {
	t.Helper()
	schema := engine.GetSchemaForNamespace("test")
	for _, relationship := range []bool{true, false} {
		scope, binding := knowledgepolicy.ScopeNode, knowledgepolicy.DecayProfileBinding{Name: "sources", ProfileRef: "nodes", TargetLabels: []string{"Source"}}
		if relationship {
			scope, binding = knowledgepolicy.ScopeEdge, knowledgepolicy.DecayProfileBinding{Name: "links", ProfileRef: "relationships", TargetEdgeType: "LINK", IsEdge: true}
		}
		binding.PropertyRules = []knowledgepolicy.DecayProfilePropertyRule{{PropertyPath: "summary", HalfLifeSeconds: 1}}
		require.NoError(t, schema.CreateDecayProfileBundle(knowledgepolicy.DecayProfileBundle{Name: binding.ProfileRef, Scope: scope, Function: knowledgepolicy.DecayFunctionExponential,
			HalfLifeSeconds: 3600 * 24 * 365, VisibilityThreshold: 0.1, ScoreFrom: knowledgepolicy.ScoreFromCreated, Enabled: true, DecayEnabled: true}))
		require.NoError(t, schema.CreateDecayProfileBinding(binding))
	}
	engine.SetDecayEnabled(true)
}

// storeThatHidesASummary has a relationship r and a node s, both with a summary that decay
// hides, and a node e without properties.
func storeThatHidesASummary(t *testing.T) (storage.Engine, *StorageExecutor) {
	t.Helper()
	engine := newTestMemoryEngine(t).BadgerEngine
	hideSummaries(t, engine)
	store, old := storage.NewNamespacedEngine(engine, "test"), time.Now().Add(-time.Hour)
	for _, node := range []*storage.Node{
		{ID: "a", Labels: []string{"Doc"}}, {ID: "b", Labels: []string{"Doc"}}, {ID: "e", Labels: []string{"Empty"}},
		{ID: "s", Labels: []string{"Source"}, Properties: map[string]any{"title": "node", "summary": "hidden"}},
	} {
		node.CreatedAt, node.UpdatedAt = old, old
		_, err := store.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "LINK", CreatedAt: old, UpdatedAt: old,
		Properties: map[string]any{"title": "bridge", "summary": "hidden", "vector": []float64{1, 0}}}))
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	for _, text := range []string{
		"CREATE FULLTEXT INDEX links FOR ()-[r:LINK]-() ON EACH [r.title]",
		"CREATE VECTOR INDEX vectors FOR ()-[r:LINK]-() ON (r.vector) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
	} {
		_, err := exec.Execute(t.Context(), text, nil)
		require.NoError(t, err, text)
	}
	return store, exec
}

// What decay hides of the source of a SET does not become a property of the target, and the
// source keeps it.
func TestSettingAnEntityFromAnotherOneCopiesNothingHidden(t *testing.T) {
	const (
		links   = "MATCH ()-[r:LINK]->() "
		vectors = "CALL db.index.vector.queryRelationships('vectors', 1, [1.0, 0.0]) YIELD relationship AS r "
		sources = "MATCH (r:Source) "
	)
	for _, source := range []string{links, links + "SET r.seen = 1 WITH r ", vectors, vectors + "SET r.seen = 1 WITH r ", "CALL { " + links + "RETURN r } WITH r ", sources, sources + "SET r.seen = 1 WITH r ", "CALL { " + sources + "RETURN r } WITH r "} {
		for _, write := range []string{
			"MATCH (e:Empty) SET e += r", "MATCH (e:Empty) SET e = r", "MATCH (e:Empty) SET e += properties(r)", "CREATE (e:Copy) SET e = r", "CREATE (e:Copy) SET e += r",
			"MERGE (e:Copy {title: 'new'}) ON CREATE SET e += r", "MATCH (e:Empty) FOREACH (one IN [1] | SET e += r)",
		} {
			t.Run(source+write, func(t *testing.T) {
				store, exec := storeThatHidesASummary(t)
				_, err := exec.Execute(t.Context(), source+write, nil)
				require.NoError(t, err)
				copies := 0
				nodes, err := store.AllNodes(t.Context())
				require.NoError(t, err)
				for _, node := range nodes {
					if len(node.Labels) == 1 && (node.Labels[0] == "Empty" || node.Labels[0] == "Copy") && len(node.Properties) != 0 {
						copies++
						require.Contains(t, []any{"bridge", "node"}, node.Properties["title"])
						require.NotContains(t, node.Properties, "summary")
					}
				}
				require.Equal(t, 1, copies)
				edge, err := store.GetEdge(t.Context(), "r")
				require.NoError(t, err)
				require.Equal(t, "hidden", edge.Properties["summary"])
				node, err := store.GetNode(t.Context(), "s")
				require.NoError(t, err)
				require.Equal(t, "hidden", node.Properties["summary"])
			})
		}
	}
}

// A SET from the entity itself, under whatever name, copies nothing to another one. So it
// removes nothing that decay hides, which the statement cannot have seen (N152-1502).
func TestSettingAnEntityFromItselfKeepsWhatDecayHides(t *testing.T) {
	const (
		node    = "MATCH (s:Source) "
		link    = "MATCH ()-[s:LINK]->() "
		words   = "CALL db.index.fulltext.queryRelationships('links', 'bridge') YIELD relationship AS s "
		vectors = "CALL db.index.vector.queryRelationships('vectors', 1, [1.0, 0.0]) YIELD relationship AS s "
	)
	statements := []string{
		node + "MERGE (o:Source {title: 'node'}) ON MATCH SET o = o", node + "MERGE (o:Source {title: 'node'}) ON MATCH SET o = s",
		node + "MERGE (o:Source {title: 'node'}) ON MATCH SET o += s", "MERGE (s:Source {title: 'node'}) ON MATCH SET s = s",
		node + "MATCH (o:Source) SET s = o", node + "MATCH (o:Source) SET s += o",
		"MATCH (a)-[:LINK]->(b) MERGE (a)-[s:LINK]->(b) ON MATCH SET s = s", link + "MATCH ()-[o:LINK]->() SET s = o",
		words + "MATCH ()-[o:LINK]->() SET s = o", vectors + "MATCH ()-[o:LINK]->() SET o = s", vectors + "MATCH ()-[o:LINK]->() SET o += s",
	}
	for _, source := range []string{node, link, words, vectors} {
		for _, write := range []string{
			"SET s = s", "SET s += s", "WITH s AS a, s AS b SET a = b", "WITH s AS a, s AS b SET a += b", "WITH s, {held: s} AS m SET s = m.held",
			"WITH s, [s] AS list SET s = list[0]", "SET s = head([s])", "SET s = s SET s = s", "FOREACH (one IN [1, 2] | SET s = s)", "FOREACH (one IN [s] | SET s = one)",
			"UNWIND [1, 2] AS number SET s = s", "WITH collect(s) AS list UNWIND list AS s SET s = s",
		} {
			statements = append(statements, source+write)
		}
	}
	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			store, exec := storeThatHidesASummary(t)
			_, err := exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			stored, err := store.GetNode(t.Context(), "s")
			require.NoError(t, err)
			require.Equal(t, map[string]any{"title": "node", "summary": "hidden"}, stored.Properties)
			edge, err := store.GetEdge(t.Context(), "r")
			require.NoError(t, err)
			require.Equal(t, map[string]any{"title": "bridge", "summary": "hidden", "vector": []float64{1, 0}}, edge.Properties)
			nodes, err := store.AllNodes(t.Context())
			require.NoError(t, err)
			require.Len(t, nodes, 4)
		})
	}
	// A map is no entity: what it does not name goes, also what is hidden.
	for _, write := range []string{"SET s = {title: 'node'}", "SET s = $map", "SET s = properties(s)"} {
		t.Run(write, func(t *testing.T) {
			store, exec := storeThatHidesASummary(t)
			_, err := exec.Execute(t.Context(), node+write, map[string]any{"map": map[string]any{"title": "node"}})
			require.NoError(t, err)
			stored, err := store.GetNode(t.Context(), "s")
			require.NoError(t, err)
			require.Equal(t, map[string]any{"title": "node"}, stored.Properties)
		})
	}
}

// An older version of an entity has the same ID, and a SET from it brings its properties back.
// What decay hides of the present state stays as it is now.
func TestSettingAnEntityFromItsOlderVersionKeepsWhatDecayHides(t *testing.T) {
	const (
		texts = "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row "
		label = "CALL db.temporal.asOf('Source', 'key', 'k', 'from', 'to', $at, $at, 0) YIELD node AS old "
	)
	for _, form := range []struct{ statement, node, link string }{
		{texts + "WITH row.m AS old MATCH (now:Source) SET now = old", "7 <nil> later", "8 new later"},
		{texts + "WITH row.m AS old MATCH (now:Source) SET now += old", "7 new later", "8 new later"},
		{label + "MATCH (now:Source) SET now = old", "7 <nil> later", "8 new later"},
		{texts + "WITH row.r AS old MATCH ()-[now:LINK]->() SET now = old", "8 new later", "7 <nil> later"},
		{texts + "WITH row.r AS old MATCH ()-[now:LINK]->() SET now += old", "8 new later", "7 new later"},
	} {
		t.Run(form.statement, func(t *testing.T) {
			engine := newHistoricalQueryStore(t)
			hideSummaries(t, engine)
			store, old := storage.NewNamespacedEngine(engine, "test"), time.Now().Add(-time.Hour)
			for id, labels := range map[storage.NodeID][]string{"s": {"Source"}, "e": {"End"}} {
				_, err := store.CreateNode(t.Context(), &storage.Node{ID: id, Labels: labels, CreatedAt: old, UpdatedAt: old,
					Properties: map[string]any{"key": "k", "page": int64(7), "summary": "hidden", "from": old.UTC()}})
				require.NoError(t, err)
			}
			require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "s", EndNode: "e", Type: "LINK", CreatedAt: old, UpdatedAt: old,
				Properties: map[string]any{"page": int64(7), "summary": "hidden"}}))
			time.Sleep(5 * time.Millisecond)
			params := map[string]any{"at": time.Now().UTC()}
			time.Sleep(5 * time.Millisecond)
			exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
			for _, statement := range []string{"MATCH (n:Source)-[r:LINK]->() SET n.page = 8, n.more = 'new', n.summary = 'later', r.page = 8, r.more = 'new', r.summary = 'later'", form.statement} {
				_, err := exec.Execute(t.Context(), statement, params)
				require.NoError(t, err, statement)
			}
			node, err := store.GetNode(t.Context(), "s")
			require.NoError(t, err)
			edge, err := store.GetEdge(t.Context(), "r")
			require.NoError(t, err)
			require.Equal(t, form.node, fmt.Sprint(node.Properties["page"], " ", node.Properties["more"], " ", node.Properties["summary"]))
			require.Equal(t, form.link, fmt.Sprint(edge.Properties["page"], " ", edge.Properties["more"], " ", edge.Properties["summary"]))
		})
	}
}

// Reading a relationship that a search has found once more, to write it, is work that
// PROFILE shows. Whoever deletes it needs nothing of its body.
func TestProfileCountsTheReadingOfWhatIsWritten(t *testing.T) {
	const found = "PROFILE CALL db.index.vector.queryRelationships('vectors', 1, [1.0, 0.0]) YIELD relationship AS r "
	for statement, reads := range map[string]int64{found + "RETURN r.title": 0, found + "SET r.seen = 1": 1, found + "SET r.seen = 1 SET r.again = 2": 1, found + "DELETE r": 0} {
		t.Run(statement, func(t *testing.T) {
			_, exec := storeThatHidesASummary(t)
			result, err := exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			plan, counted := executionPlanFromResult(t, result), int64(0)
			if read := planOperatorOfType(plan.Root, "RelationshipByIdSeek"); read != nil {
				counted = read.DBHits
			}
			require.Equal(t, reads, counted)
		})
	}
}

// Cypher stores an update in few places, and each has a whole image by then. A new one
// fails here until it is clear where its image comes from (N152-1502).
func TestEveryUpdateOfCypherStoresAWholeImage(t *testing.T) {
	const locked = "the row was locked by lockRowForWrite, which reads whole what is not"
	known := map[string]string{
		"persistSetEntities": locked, "pipelineApplyAdmittedRemove": locked, "callSetVectorProperty": locked,
		"applyInlineEmbeddingMutations": "it reads the whole node itself", "installPersistedProcedure": "it reads the whole node itself",
		"mutateNodeWithObservation": "the one way of the clauses to the store", "mutateEdgeWithObservation": "the same for relationships",
		"UpdateNode": "the transaction hands the update on", "UpdateEdge": "the transaction hands the update on",
	}
	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	found := make(map[string]bool)
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, declared := range file.Decls {
			name := "a variable of the package"
			if function, ok := declared.(*ast.FuncDecl); ok {
				name = function.Name.Name
			}
			ast.Inspect(declared, func(node ast.Node) bool {
				var called *ast.Ident
				switch node := node.(type) {
				case *ast.SelectorExpr: // also one that is called later, by another name
					called = node.Sel
				case *ast.CallExpr:
					called, _ = node.Fun.(*ast.Ident)
				}
				if called != nil {
					switch called.Name {
					case "UpdateNode", "UpdateEdge", "UpdateGraphNode", "UpdateGraphNodeInScope", "UpsertGraphNode", "ApplyNodeUpdate", "mutateNodeWithObservation", "mutateEdgeWithObservation":
						found[name] = true
					}
				}
				return true
			})
		}
	}
	for function := range found {
		require.Contains(t, known, function, "it stores an update: where does its image come from?")
	}
	for function := range known {
		require.True(t, found[function], "%s stores no update any more: take it from the list", function)
	}
}
