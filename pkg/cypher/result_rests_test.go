package cypher

import (
	"fmt"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// otherDatabase is a client at home in the default database, beside the database docs with one
// node, which is also the part d of the composite database everything.
type otherDatabase struct {
	manager *multidb.DatabaseManager
	client  *StorageExecutor
}

func newOtherDatabase(t *testing.T) *otherDatabase {
	t.Helper()
	base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	manager, err := multidb.NewDatabaseManager(t.Context(), base, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = manager.Close() })
	require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "docs"}))
	require.NoError(t, manager.CreateCompositeDatabase(t.Context(), "everything", []multidb.ConstituentRef{{Alias: "d", DatabaseName: "docs", Type: "local", AccessMode: "read_write"}}))
	home, err := manager.GetStorage(manager.DefaultDatabaseName())
	require.NoError(t, err)
	f := &otherDatabase{manager: manager, client: NewStorageExecutor(home)}
	f.client.SetDatabaseManager(&testDatabaseManagerAdapter{manager: manager})
	f.write(t, "CREATE (:Doc)")
	return f
}

// write is what another client does in docs.
func (f *otherDatabase) write(t *testing.T, statement string) {
	t.Helper()
	docs, err := f.manager.GetStorage("docs")
	require.NoError(t, err)
	_, err = NewStorageExecutor(docs).Execute(t.Context(), statement, nil)
	require.NoError(t, err)
}

const countDocs = "MATCH (n:Doc) RETURN count(n) AS c"

// otherDatabaseReads are the statements that count the nodes of docs from another database, with
// the name of the column open.
var otherDatabaseReads = map[string]string{
	"USE":                                  "USE docs MATCH (n:Doc) RETURN count(n) AS %s",
	"USE of a part":                        "USE everything.d MATCH (n:Doc) RETURN count(n) AS %s",
	"USE in a subquery":                    "USE everything CALL { USE everything.d " + countDocs + " } RETURN c AS %s",
	"apoc.cypher.run":                      "CALL apoc.cypher.run('USE docs " + countDocs + "', {}) YIELD value RETURN value.c AS %s",
	"apoc.cypher.run, a parameter":         "CALL apoc.cypher.run($text, {}) YIELD value RETURN value.c AS %s",
	"apoc.cypher.run, in a subquery":       "CALL { CALL apoc.cypher.run('USE docs " + countDocs + "', {}) YIELD value RETURN value.c AS c } RETURN c AS %s",
	"apoc.cypher.run, a part":              "CALL apoc.cypher.run('USE everything.d " + countDocs + "', {}) YIELD value RETURN value.c AS %s",
	"apoc.cypher.run, a part's subquery":   "CALL apoc.cypher.run('USE everything CALL { USE everything.d " + countDocs + " } RETURN c', {}) YIELD value RETURN value.c AS %s",
	"apoc.cypher.run, one inside another":  "CALL apoc.cypher.run(\"CALL apoc.cypher.run('USE docs " + countDocs + "', {}) YIELD value RETURN value.c AS c\", {}) YIELD value RETURN value.c AS %s",
	"apoc.cypher.doitall":                  "CALL apoc.cypher.doitall('USE docs " + countDocs + "', {}) YIELD value RETURN value.c AS %s",
	"beside what is read in the first one": "MATCH (m) WITH count(m) AS others CALL apoc.cypher.run('USE docs " + countDocs + "', {}) YIELD value RETURN value.c AS %s",
}

func (f *otherDatabase) ask(t *testing.T, statement, column string) string {
	t.Helper()
	result, err := f.client.Execute(t.Context(), strings.ReplaceAll(statement, "%s", column), map[string]any{"text": "USE docs " + countDocs})
	require.NoError(t, err, statement)
	return fmt.Sprint(result.Rows)
}

// The result of a statement is kept, and ends when something is written in a database that it has
// read, whoever writes it and wherever in the statement the database is selected.
func TestKeptResultEndsWithAWriteInTheOtherDatabase(t *testing.T) {
	for name, statement := range otherDatabaseReads {
		t.Run(name, func(t *testing.T) {
			f := newOtherDatabase(t)
			require.Equal(t, "[[1]]", f.ask(t, statement, "x"))
			require.Equal(t, "[[1]]", f.ask(t, statement, "x"))
			f.write(t, "CREATE (:Doc)")
			require.Equal(t, "[[2]]", f.ask(t, statement, "x"), "another client has written")
			_, err := f.client.Execute(t.Context(), "USE docs CREATE (:Doc)", nil)
			require.NoError(t, err)
			require.Equal(t, "[[3]]", f.ask(t, statement, "x"), "the client itself has written")

			if strings.Contains(statement, "everything") {
				return
			}
			require.NoError(t, f.manager.DropCompositeDatabase(t.Context(), "everything"))
			require.NoError(t, f.manager.DropDatabase(t.Context(), "docs"))
			require.NoError(t, f.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "docs"}))
			f.write(t, "CREATE (:Doc), (:Doc), (:Doc), (:Doc), (:Doc)")
			require.Equal(t, "[[5]]", f.ask(t, statement, "x"), "another database has the name")
		})
	}
}

// While nothing changes the result is given again without a look at the other database.
func TestKeptResultOfAnotherDatabaseIsGivenAgain(t *testing.T) {
	for name, statement := range otherDatabaseReads {
		if name == "USE" {
			continue // it goes on in docs, with the cache of an executor there
		}
		t.Run(name, func(t *testing.T) {
			f := newOtherDatabase(t)
			f.ask(t, statement, "x")
			hits, _, _, _, _ := f.client.cache.Stats()
			require.Equal(t, "[[1]]", f.ask(t, statement, "x"))
			again, _, _, _, _ := f.client.cache.Stats()
			require.Greater(t, again, hits)
		})
	}
}

// A statement that reads another database once for each of its rows notes it once, and not at all
// any more when it has changed meanwhile.
func TestNotesDoNotGrowWithTheStatement(t *testing.T) {
	statement := &statementExecutionContext{Context: t.Context()}
	statement.notes.wanted = true
	for range 100 {
		statement.notes.take(resultRests{databases: []usedDatabase{{name: "docs", database: "docs", state: databaseState{graph: 7}}}})
	}
	rests, keeps := statement.notes.taken()
	require.True(t, keeps)
	require.Len(t, rests.databases, 1)

	visited := 0
	for version := range uint64(100) {
		keptStatements(statement, func(notes *resultNotes) {
			visited++
			notes.take(resultRests{databases: []usedDatabase{{name: "docs", database: "docs", state: databaseState{graph: 8 + version}}}})
		})
	}
	rests, keeps = statement.notes.taken()
	require.False(t, keeps)
	require.Len(t, rests.databases, 1)
	require.Equal(t, 1, visited)
}
