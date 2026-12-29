package cypher

import (
	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The search of the other database follows its graph a moment later, and its service can be
// replaced. A result that rests on a search there ends with either, as in the database itself.
func TestKeptResultEndsWithTheSearchOfTheOtherDatabase(t *testing.T) {
	const retrieve = "CALL db.rretrieve({query: 'alpha', limit: 5}) YIELD node RETURN node.content AS content"
	for name, statement := range map[string]string{
		"USE":                       "USE docs " + retrieve,
		"USE in a subquery":         "USE everything CALL { USE everything.d " + retrieve + " } RETURN content",
		"apoc.cypher.run":           "CALL apoc.cypher.run(\"USE docs " + retrieve + "\", {}) YIELD value RETURN value.content AS content",
		"apoc.cypher.run, a part":   "CALL apoc.cypher.run(\"USE everything CALL { USE everything.d " + retrieve + " } RETURN content\", {}) YIELD value RETURN value.content AS content",
		"apoc.cypher.run, a part's": "CALL apoc.cypher.run(\"USE everything.d " + retrieve + "\", {}) YIELD value RETURN value.content AS content",
	} {
		t.Run(name, func(t *testing.T) {
			f := newOtherDatabase(t)
			docs, err := f.manager.GetStorage("docs")
			require.NoError(t, err)
			id, err := docs.CreateNode(t.Context(), &storage.Node{ID: "found", Labels: []string{"Doc"}, Properties: map[string]any{"content": "alpha"}})
			require.NoError(t, err)
			service := func() *search.Service {
				created := search.NewService(docs, 2, nil)
				t.Cleanup(func() { _ = created.Close() })
				require.NoError(t, created.BuildIndexes(t.Context()))
				return created
			}
			current := service()
			f.client.SetSearchServiceResolver(f.manager.DefaultDatabaseName(), func(database string) *search.Service {
				if database == "docs" {
					return current
				}
				return nil
			})
			ask := func() string {
				result, err := f.client.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
				return fmt.Sprint(result.Rows)
			}
			require.Equal(t, "[[alpha]]", ask())
			require.Equal(t, "[[alpha]]", ask())
			graph, _, err := storage.ReadGraphMutationVersion(docs)
			require.NoError(t, err)
			require.NoError(t, current.RemoveNode(id))
			require.Equal(t, "[]", ask(), "the index has changed")
			current = service()
			require.Equal(t, "[[alpha]]", ask(), "another service has taken its place")
			after, _, err := storage.ReadGraphMutationVersion(docs)
			require.NoError(t, err)
			require.Equal(t, graph, after, "the graph has not changed")
		})
	}
}

// Nothing tells when the data on another server change, so no result that rests on them is kept,
// wherever in the statement they are read.
func TestResultOfAnotherServerIsNotKept(t *testing.T) {
	const count = " MATCH (n:RemoteDoc) RETURN count(n) AS c"
	for name, body := range map[string]string{
		"a subquery":             "USE remote_modes CALL { USE remote_modes.one" + count + " } RETURN c",
		"the part itself":        "USE remote_modes.one" + count,
		"beside a second server": "USE remote_modes CALL { USE remote_modes.two MATCH (m) RETURN count(m) AS m } CALL { USE remote_modes.one" + count + " } RETURN c",
	} {
		t.Run(name, func(t *testing.T) {
			composite, stores := newRemoteModeExecutor(t, [2]string{"owner", "owner"})
			manager := composite.dbManager.(*testDatabaseManagerAdapter).manager
			home, err := manager.GetStorage(manager.DefaultDatabaseName())
			require.NoError(t, err)
			client := NewStorageExecutor(home)
			client.SetDatabaseManager(composite.dbManager)
			for i := range 3 {
				for _, statement := range []string{"CALL apoc.cypher.run($body, {}) YIELD value RETURN value.c AS c", body} {
					result, err := client.Execute(t.Context(), statement, map[string]any{"body": body})
					require.NoError(t, err)
					require.Equal(t, fmt.Sprintf("[[%d]]", i), fmt.Sprint(result.Rows), statement)
				}
				_, err = stores[0].CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("later", i)), Labels: []string{"RemoteDoc"}})
				require.NoError(t, err)
			}
		})
	}
}

// engineWithoutRevision is an engine as a program can wrap it: it has only what Engine asks for.
type engineWithoutRevision struct{ storage.Engine }

// Where no revision tells the changes of the own database, nothing of it is kept.
func TestResultOfADatabaseWithoutARevisionIsNotKept(t *testing.T) {
	composite, _ := newRemoteModeExecutor(t, [2]string{"owner", "owner"})
	remote, err := composite.dbManager.(*testDatabaseManagerAdapter).manager.GetStorage("remote_modes.one")
	require.NoError(t, err)
	_, known := databaseStateOf(remote, nil)
	require.False(t, known, "a part of a composite database on another server")

	inner := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(engineWithoutRevision{inner})
	for i := range 4 { // the first node also makes its label known, which is a change of the schema
		for range 2 {
			result, err := exec.Execute(t.Context(), "MATCH (n:Doc) RETURN count(n) AS c", nil)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("[[%d]]", i), fmt.Sprint(result.Rows))
		}
		_, err := inner.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("n", i)), Labels: []string{"Doc"}})
		require.NoError(t, err)
	}
}

// A list of indexes or constraints ends with a schema command, whoever gives it and wherever in
// the statement the list is read: also in the client's own database.
func TestKeptSchemaListsEndWithASchemaCommand(t *testing.T) {
	const indexes, constraints = "CALL db.indexes() YIELD name RETURN count(name) AS c", "CALL db.constraints() YIELD name RETURN count(name) AS c"
	places := map[string]string{
		"the own database":        "%s",
		"apoc.cypher.run":         "CALL apoc.cypher.run('USE docs %s', {}) YIELD value RETURN value.c AS c",
		"apoc.cypher.run, a part": "CALL apoc.cypher.run('USE everything.d %s', {}) YIELD value RETURN value.c AS c",
		"USE in a subquery":       "USE everything CALL { USE everything.d %s } RETURN c",
		"the whole composite":     "CALL apoc.cypher.run('USE everything %s', {}) YIELD value RETURN value.c AS c",
	}
	for name, place := range places {
		t.Run(name, func(t *testing.T) {
			f := newOtherDatabase(t)
			database := "docs"
			if name == "the own database" {
				database = f.manager.DefaultDatabaseName()
			}
			store, err := f.manager.GetStorage(database)
			require.NoError(t, err)
			other := NewStorageExecutor(store) // another client, with a cache of its own
			count := func(list string) int {
				statement := fmt.Sprintf(place, list)
				first, err := f.client.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				again, err := f.client.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
				require.Equal(t, first.Rows, again.Rows)
				return int(first.Rows[0][0].(int64))
			}
			before := [2]int{count(indexes), count(constraints)}
			for _, step := range []struct {
				command              string
				indexes, constraints int
			}{
				{"CREATE INDEX by_title FOR (n:Doc) ON (n.title)", 1, 0},
				{"CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE", 2, 1},
				{"DROP CONSTRAINT doc_id", 1, 0},
				{"DROP INDEX by_title", 0, 0},
			} {
				_, err := other.Execute(t.Context(), step.command, nil)
				require.NoError(t, err)
				require.Equal(t, before[0]+step.indexes, count(indexes), "indexes after %s", step.command)
				require.Equal(t, before[1]+step.constraints, count(constraints), "constraints after %s", step.command)
			}
			hits, _, _, _, _ := f.client.cache.Stats()
			require.Positive(t, hits, "the lists are kept as long as nothing changes")
		})
	}
}

// The state that a list of indexes shows for a vector index is a part of its search service.
func TestKeptIndexListShowsTheEndOfAPopulation(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	service := search.NewService(store, 2, nil)
	t.Cleanup(func() { _ = service.Close() })
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec := NewStorageExecutor(store)
	exec.SetSearchService(service)
	_, err := exec.Execute(t.Context(), "CREATE VECTOR INDEX by_vector FOR (n:Doc) ON (n.vector) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}", nil)
	require.NoError(t, err)
	state := func() any {
		result, err := exec.Execute(t.Context(), "CALL db.indexes() YIELD name, state WHERE name = 'by_vector' RETURN state", nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, 1)
		return result.Rows[0][0]
	}
	require.NoError(t, service.AwaitVectorIndexOnline(t.Context(), "by_vector", 10*time.Second))
	require.Equal(t, search.VectorIndexOnline, state())
	population := service.BeginVectorIndexPopulation("by_vector", search.VectorIndexTarget{Label: "Doc", Property: "vector"})
	require.Equal(t, search.VectorIndexPopulating, state())
	require.Equal(t, search.VectorIndexPopulating, state())
	require.NoError(t, population.Populate(t.Context(), true))
	require.Equal(t, search.VectorIndexOnline, state())
}
