package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// newWriteAfterProcedureCallExecutor creates the three labelled nodes that
// CALL db.labels() yields, each holding the stored values a write tail must
// not change when the tail's pipeline leaves the node out.
func newWriteAfterProcedureCallExecutor(t *testing.T) *StorageExecutor {
	t.Helper()
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "write_after_procedure_call"))
	_, err := exec.Execute(t.Context(), `
		CREATE (a:Aa {id: 1, status: 'old', keep: 'x', visits: 0}),
		       (b:Bb {id: 2, status: 'old', keep: 'x', visits: 0}),
		       (c:Cc {id: 3, status: 'old', keep: 'x', visits: 0})`, nil)
	require.NoError(t, err)
	return exec
}

// requireNodeState returns id, status, keep, visits, best for every node in id
// order.
func requireNodeState(t *testing.T, exec *StorageExecutor) [][]interface{} {
	t.Helper()
	result, err := exec.Execute(t.Context(), `
		MATCH (n)
		RETURN n.id AS id, n.status AS status, n.keep AS keep, n.visits AS visits, n.best AS best
		ORDER BY id`, nil)
	require.NoError(t, err)
	return result.Rows
}

func countSeenNodes(t *testing.T, exec *StorageExecutor) [][]interface{} {
	t.Helper()
	result, err := exec.Execute(t.Context(), `MATCH (p:Seen) RETURN count(p) AS c`, nil)
	require.NoError(t, err)
	return result.Rows
}

// A tail that writes after CALL … YIELD runs once over the whole yielded row
// set, so WITH … LIMIT, DISTINCT, collect and RETURN … aggregation scope all
// yielded rows before the write executes.
func TestWriteAfterProcedureCallWritesOnce(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		t.Run("set after ORDER BY LIMIT 1 changes one node", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH label ORDER BY label LIMIT 1
				MATCH (n) WHERE label IN labels(n)
				SET n.status = 'new'
				RETURN n.id AS id`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
			require.Equal(t, [][]interface{}{
				{int64(1), "new", "x", int64(0), nil},
				{int64(2), "old", "x", int64(0), nil},
				{int64(3), "old", "x", int64(0), nil},
			}, requireNodeState(t, exec))
		})

		t.Run("map set after ORDER BY LIMIT 1 keeps other nodes' properties", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH label ORDER BY label LIMIT 1
				MATCH (n) WHERE label IN labels(n)
				SET n = {id: n.id, status: 'new'}
				RETURN n.id AS id, n.status AS status, n.keep AS keep`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1), "new", nil}}, result.Rows)
			require.Equal(t, [][]interface{}{
				{int64(1), "new", nil, nil, nil},
				{int64(2), "old", "x", int64(0), nil},
				{int64(3), "old", "x", int64(0), nil},
			}, requireNodeState(t, exec))
		})

		t.Run("set after WITH collect uses the aggregated row", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH collect(label) AS ls
				MATCH (n) WHERE n.id = size(ls)
				SET n.status = 'new'
				RETURN n.id AS id`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(3)}}, result.Rows)
			require.Equal(t, [][]interface{}{
				{int64(1), "old", "x", int64(0), nil},
				{int64(2), "old", "x", int64(0), nil},
				{int64(3), "new", "x", int64(0), nil},
			}, requireNodeState(t, exec))
		})

		t.Run("set after WITH DISTINCT runs once", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH DISTINCT 1 AS one
				MATCH (n:Aa)
				SET n.visits = n.visits + 1
				RETURN n.visits AS v`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
			require.Equal(t, [][]interface{}{
				{int64(1), "old", "x", int64(1), nil},
				{int64(2), "old", "x", int64(0), nil},
				{int64(3), "old", "x", int64(0), nil},
			}, requireNodeState(t, exec))
		})

		t.Run("create after ORDER BY LIMIT 1 creates one node", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH label ORDER BY label LIMIT 1
				CREATE (p:Seen {l: label})
				RETURN p.l AS l`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"Aa"}}, result.Rows)
			require.Equal(t, [][]interface{}{{int64(1)}}, countSeenNodes(t, exec))
		})

		t.Run("merge after ORDER BY LIMIT 1 creates one node", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH label ORDER BY label LIMIT 1
				MERGE (p:Seen {l: label})
				RETURN p.l AS l`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"Aa"}}, result.Rows)
			require.Equal(t, [][]interface{}{{int64(1)}}, countSeenNodes(t, exec))
		})

		t.Run("create with count returns one aggregate row", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				CREATE (p:Seen {l: label})
				RETURN count(p) AS c`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(3)}}, result.Rows)
			require.Equal(t, [][]interface{}{{int64(3)}}, countSeenNodes(t, exec))
		})

		t.Run("create after WITH collect creates one node", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH collect(label) AS ls
				CREATE (p:Seen {ls: ls})
				RETURN count(p) AS c`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
			require.Equal(t, [][]interface{}{{int64(1)}}, countSeenNodes(t, exec))
		})

		t.Run("create after WITH DISTINCT creates one node", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				WITH DISTINCT 1 AS one
				CREATE (p:Seen {one: one})
				RETURN count(p) AS c`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
			require.Equal(t, [][]interface{}{{int64(1)}}, countSeenNodes(t, exec))
		})

		t.Run("ORDER BY LIMIT after create sees every created row", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				CREATE (p:Seen {l: label})
				RETURN p.l AS l
				ORDER BY l DESC LIMIT 1`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"Cc"}}, result.Rows)
			require.Equal(t, [][]interface{}{{int64(3)}}, countSeenNodes(t, exec))
		})

		t.Run("count after set returns one aggregate row", func(t *testing.T) {
			exec := newWriteAfterProcedureCallExecutor(t)
			result, err := exec.Execute(t.Context(), `
				CALL db.labels() YIELD label
				MATCH (n) WHERE label IN labels(n)
				SET n.best = true
				RETURN count(n) AS c`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(3)}}, result.Rows)
			require.Equal(t, [][]interface{}{
				{int64(1), "old", "x", int64(0), true},
				{int64(2), "old", "x", int64(0), true},
				{int64(3), "old", "x", int64(0), true},
			}, requireNodeState(t, exec))
		})

		t.Run("fulltext set after ORDER BY LIMIT 1 changes one node", func(t *testing.T) {
			store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "write_after_fulltext")
			service := search.NewService(store, search.DefaultVectorDimensions, nil)
			t.Cleanup(func() { require.NoError(t, service.Close()) })
			exec := NewStorageExecutor(store)
			exec.SetSearchService(service)
			_, err := exec.Execute(t.Context(), `
				CREATE (a:Doc {id: 1, title: 'apple', status: 'old'}),
				       (b:Doc {id: 2, title: 'apple', status: 'old'}),
				       (c:Doc {id: 3, title: 'apple', status: 'old'})`, nil)
			require.NoError(t, err)
			_, err = exec.Execute(t.Context(), `CREATE FULLTEXT INDEX docs FOR (n:Doc) ON EACH [n.title]`, nil)
			require.NoError(t, err)
			result, err := exec.Execute(t.Context(), `
				CALL db.index.fulltext.queryNodes('docs', 'apple') YIELD node
				WITH node ORDER BY node.id LIMIT 1
				SET node.status = 'new'
				RETURN node.id AS id`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)

			stored, err := exec.Execute(t.Context(), `MATCH (n:Doc) RETURN n.id AS id, n.status AS status ORDER BY id`, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{
				{int64(1), "new"},
				{int64(2), "old"},
				{int64(3), "old"},
			}, stored.Rows)
		})
	})
}
