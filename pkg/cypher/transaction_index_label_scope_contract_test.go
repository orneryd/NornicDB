package cypher

import (
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestTransactionIndexedOwnWritesAtSmallLabelScope exercises the public
// indexed read paths when retained peer churn makes the pinned label
// population the cheaper repair source: the transaction's own staged create
// and relabel remain visible while a post-BEGIN peer creation stays excluded.
func TestTransactionIndexedOwnWritesAtSmallLabelScope(t *testing.T) {
	for _, tc := range []struct {
		name string
		ddl  string
		read func(id string) string
	}{
		{
			name: "property",
			ddl:  "CREATE INDEX idx_person_id FOR (n:Person) ON (n.id)",
			read: func(id string) string {
				return fmt.Sprintf("MATCH (n:Person {id:'%s'}) RETURN n.id AS id", id)
			},
		},
		{
			name: "composite",
			ddl:  "CREATE INDEX idx_person_id_tag FOR (n:Person) ON (n.id, n.tag)",
			read: func(id string) string {
				return fmt.Sprintf("MATCH (n:Person {id:'%s', tag:'t'}) RETURN n.id AS id", id)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
			require.NoError(t, err)
			store := storage.NewNamespacedEngine(base, "ixscope")
			exec := NewStorageExecutor(store)
			peer := NewStorageExecutor(store)
			run := func(e *StorageExecutor, query string, params map[string]interface{}) [][]interface{} {
				t.Helper()
				result, err := e.Execute(ctx, query, params)
				require.NoError(t, err, query)
				return result.Rows
			}
			run(exec, tc.ddl, nil)
			run(exec, "CREATE (:Person {id:'seed', tag:'t'})", nil)
			run(exec, "CREATE (:Other {id:'relabel', tag:'t'})", nil)
			run(exec, "BEGIN", nil)
			t.Cleanup(func() { _, _ = exec.Execute(ctx, "ROLLBACK", nil) })
			for i := 0; i < 20; i++ {
				run(peer, "CREATE (:Other {id:$id, tag:'t'})", map[string]interface{}{"id": fmt.Sprintf("churn-%02d", i)})
			}
			run(peer, "CREATE (:Person {id:'peer', tag:'t'})", nil)
			run(exec, "CREATE (:Person {id:'own-create', tag:'t'})", nil)
			run(exec, "MATCH (n:Other {id:'relabel'}) SET n:Person", nil)
			check := func(id string, want [][]interface{}) {
				t.Helper()
				rows := run(exec, tc.read(id), nil)
				if want == nil {
					require.Empty(t, rows, id)
					return
				}
				require.Equal(t, want, rows, id)
			}
			check("seed", [][]interface{}{{"seed"}})
			check("own-create", [][]interface{}{{"own-create"}})
			check("relabel", [][]interface{}{{"relabel"}})
			check("peer", nil)
			run(exec, "MATCH (n:Person {id:'own-create'}) DELETE n", nil)
			check("own-create", nil)
			run(exec, "MATCH (n:Person {id:'relabel'}) REMOVE n:Person", nil)
			check("relabel", nil)
			run(exec, "CREATE (:Person {id:'old-key',tag:'t'})", nil)
			run(exec, "MATCH(n:Person{id:'old-key'}) SET n.id='new-key'", nil)
			check("old-key", nil)
			check("new-key", [][]interface{}{{"new-key"}})
		})
	}
}
