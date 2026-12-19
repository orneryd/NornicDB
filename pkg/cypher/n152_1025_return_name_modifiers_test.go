package cypher

// N152-1025: RETURN's ORDER BY, SKIP and LIMIT were missed when the projection
// item was a keyword-named variable (set, as, ...). The MATCH hint and the
// flat RETURN projection cut off RETURN before scanning the modifiers, so the
// scan read the name as the keyword before it and missed the clause; the
// ORDER BY scan also read a leading ORDER BY followed by the sort key `as` as
// a name with an AS alias. Each owner is exercised on its public Execute path,
// with the result stream armed where the flat projection plan is used.

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The 26 clause keywords Neo4j accepts as variable names in these statements.
var n1521025KeywordNames = []string{
	"filter", "for", "let", "case", "when", "then", "else",
	"set", "remove", "delete", "merge", "match", "create",
	"return", "with", "where", "unwind", "call", "yield",
	"as", "by", "in", "and", "or", "xor", "not",
}

// n1521025Seed stores the reported five nodes :H with k 1 and v 3, 5, 1, 4, 2
// in this order, joined in a chain by :HT.
func n1521025Seed(t *testing.T, store storage.Engine) {
	t.Helper()
	ctx := context.Background()
	values := []int64{3, 5, 1, 4, 2}
	for index, value := range values {
		_, err := store.CreateNode(ctx, &storage.Node{
			ID:         storage.NodeID(fmt.Sprintf("h%d", index+1)),
			Labels:     []string{"H"},
			Properties: map[string]interface{}{"k": int64(1), "v": value},
		})
		require.NoError(t, err)
	}
	for index := 1; index < len(values); index++ {
		require.NoError(t, store.CreateEdge(ctx, &storage.Edge{
			ID:        storage.EdgeID(fmt.Sprintf("ht%d", index)),
			StartNode: storage.NodeID(fmt.Sprintf("h%d", index)),
			EndNode:   storage.NodeID(fmt.Sprintf("h%d", index+1)),
			Type:      "HT",
		}))
	}
}

func n1521025Executor(t *testing.T) *StorageExecutor {
	t.Helper()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "n1521025")
	n1521025Seed(t, store)
	return NewStorageExecutor(store)
}

// n1521025Values reads the v property of each result row, whether the row is
// the node itself or a projected integer value.
func n1521025Values(t *testing.T, rows [][]interface{}) []int64 {
	t.Helper()
	values := make([]int64, 0, len(rows))
	for _, row := range rows {
		require.Len(t, row, 1)
		switch value := row[0].(type) {
		case *storage.Node:
			v, ok := value.Properties["v"].(int64)
			require.Truef(t, ok, "node v property = %T(%v)", value.Properties["v"], value.Properties["v"])
			values = append(values, v)
		case int64:
			values = append(values, value)
		default:
			t.Fatalf("unexpected result value %T(%v)", value, value)
		}
	}
	return values
}

func n1521025Query(t *testing.T, ctx context.Context, exec *StorageExecutor, query string) []int64 {
	t.Helper()
	result, err := exec.Execute(ctx, query, nil)
	require.NoErrorf(t, err, "query: %s", query)
	return n1521025Values(t, result.Rows)
}

// n1521025Streamed runs query the way an auto-commit read over Bolt does, with
// a result stream armed, and returns every row the client sees.
func n1521025Streamed(t *testing.T, ctx context.Context, exec *StorageExecutor, query string) []int64 {
	t.Helper()
	run := executeStreamed(ctx, exec, query, 1)
	var rows [][]interface{}
	select {
	case <-run.stream.Started():
		streamed, done := run.stream.Next(-1)
		require.True(t, done, query)
		rows = streamed
		<-run.stream.Done()
	default:
		<-run.stream.Done()
		if run.result != nil {
			rows = run.result.Rows
		}
	}
	require.NoErrorf(t, run.err, "query: %s", query)
	return n1521025Values(t, rows)
}

func n1521025Remaining(t *testing.T, ctx context.Context, exec *StorageExecutor) []int64 {
	t.Helper()
	return n1521025Query(t, ctx, exec, "MATCH (n:H) RETURN n.v AS v ORDER BY v")
}

func TestN152_1025ReturnNameModifiers(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := context.Background()

		t.Run("hint reads every keyword name", func(t *testing.T) {
			exec := n1521025Executor(t)
			for _, name := range n1521025KeywordNames {
				t.Run(name, func(t *testing.T) {
					query := fmt.Sprintf("MATCH (%s:H) RETURN %s ORDER BY %s.v DESC LIMIT 1", name, name, name)
					require.Equal(t, []int64{5}, n1521025Query(t, ctx, exec, query), query)
				})
			}
		})

		t.Run("hint reads with where, skip and pages", func(t *testing.T) {
			exec := n1521025Executor(t)
			for _, tc := range []struct {
				query string
				want  []int64
			}{
				{"MATCH (set:H) RETURN set ORDER BY set.v DESC LIMIT 1", []int64{5}},
				{"MATCH (set:H) WHERE set.v > 0 RETURN set ORDER BY set.v DESC LIMIT 1", []int64{5}},
				{"MATCH (set:H) RETURN set ORDER BY set.v DESC SKIP 1 LIMIT 1", []int64{4}},
				{"MATCH (set:H) RETURN set ORDER BY set.v DESC SKIP 2", []int64{3, 2, 1}},
				{"MATCH (set:H) RETURN set SKIP 0 LIMIT 1", []int64{3}},
				{"MATCH (set:H) RETURN set SKIP 1 LIMIT 1", []int64{5}},
				{"MATCH (set:H) RETURN set SKIP 2 LIMIT 1", []int64{1}},
				{"MATCH (set:H) RETURN set SKIP 3 LIMIT 1", []int64{4}},
				{"MATCH (set:H) RETURN set SKIP 4 LIMIT 1", []int64{2}},
				{"MATCH (set:H) RETURN set ORDER BY set.v SKIP 0 LIMIT 1", []int64{1}},
				{"MATCH (set:H) RETURN set ORDER BY set.v SKIP 1 LIMIT 1", []int64{2}},
				{"MATCH (set:H) RETURN set ORDER BY set.v SKIP 2 LIMIT 1", []int64{3}},
				{"MATCH (set:H) RETURN set ORDER BY set.v SKIP 3 LIMIT 1", []int64{4}},
				{"MATCH (set:H) RETURN set ORDER BY set.v SKIP 4 LIMIT 1", []int64{5}},
				{"MATCH (set:H) WHERE set.v > 0 RETURN set ORDER BY set.v SKIP 0 LIMIT 1", []int64{1}},
				{"MATCH (set:H) WHERE set.v > 0 RETURN set ORDER BY set.v SKIP 1 LIMIT 1", []int64{2}},
				{"MATCH (set:H) WHERE set.v > 0 RETURN set ORDER BY set.v SKIP 2 LIMIT 1", []int64{3}},
				{"MATCH (set:H) WHERE set.v > 0 RETURN set ORDER BY set.v SKIP 3 LIMIT 1", []int64{4}},
				{"MATCH (set:H) WHERE set.v > 0 RETURN set ORDER BY set.v SKIP 4 LIMIT 1", []int64{5}},
			} {
				require.Equalf(t, tc.want, n1521025Query(t, ctx, exec, tc.query), "query: %s", tc.query)
			}
		})

		t.Run("hint reads behind a relationship", func(t *testing.T) {
			exec := n1521025Executor(t)
			for _, tc := range []struct {
				query string
				want  []int64
			}{
				{"MATCH (a:H)-[:HT]->(set:H) RETURN set ORDER BY set.v LIMIT 1", []int64{1}},
				{"MATCH (a:H)-[:HT]->(set:H) RETURN set ORDER BY set.v SKIP 1 LIMIT 1", []int64{2}},
				{"MATCH (a:H)-[:HT]->(set:H) RETURN set ORDER BY set.v DESC SKIP 1 LIMIT 1", []int64{4}},
				{"MATCH (a:H)-[:HT]->(set:H) RETURN set ORDER BY set.v DESC LIMIT 2", []int64{5, 4}},
			} {
				require.Equalf(t, tc.want, n1521025Query(t, ctx, exec, tc.query), "query: %s", tc.query)
			}
			// No sort: the window still returns one of the end nodes.
			rows := n1521025Query(t, ctx, exec, "MATCH (a:H)-[:HT]->(set:H) RETURN set SKIP 1 LIMIT 1")
			require.Len(t, rows, 1)
		})

		t.Run("hint writes", func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				query string
				want  []int64
			}{
				{
					"subquery delete ordered",
					"CALL { MATCH (set:H) RETURN set ORDER BY set.v DESC LIMIT 1 } DETACH DELETE set",
					[]int64{1, 2, 3, 4},
				},
				{
					"subquery delete ordered skip",
					"CALL { MATCH (set:H) RETURN set ORDER BY set.v DESC SKIP 1 LIMIT 1 } DETACH DELETE set",
					[]int64{1, 2, 3, 5},
				},
				{
					"collect delete ordered",
					"UNWIND COLLECT { MATCH (set:H) RETURN set ORDER BY set.v DESC LIMIT 1 } AS set DETACH DELETE set",
					[]int64{1, 2, 3, 4},
				},
				{
					"collect delete ordered skip",
					"UNWIND COLLECT { MATCH (set:H) RETURN set ORDER BY set.v DESC SKIP 1 LIMIT 1 } AS set DETACH DELETE set",
					[]int64{1, 2, 3, 5},
				},
				{
					"periodic iterate delete ordered",
					"CALL apoc.periodic.iterate('MATCH (set:H) RETURN set ORDER BY set.v DESC LIMIT 1', 'WITH set DETACH DELETE set', {batchSize: 10}) YIELD batches, total RETURN batches, total",
					[]int64{1, 2, 3, 4},
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					exec := n1521025Executor(t)
					_, err := exec.Execute(ctx, tc.query, nil)
					require.NoErrorf(t, err, "query: %s", tc.query)
					require.Equalf(t, tc.want, n1521025Remaining(t, ctx, exec), "query: %s", tc.query)
				})
			}

			t.Run("subquery delete unordered skip", func(t *testing.T) {
				exec := n1521025Executor(t)
				_, err := exec.Execute(ctx, "CALL { MATCH (set:H) RETURN set SKIP 1 LIMIT 1 } DETACH DELETE set", nil)
				require.NoError(t, err)
				require.Len(t, n1521025Remaining(t, ctx, exec), 4)
			})

			t.Run("subquery set marks ordered node", func(t *testing.T) {
				exec := n1521025Executor(t)
				_, err := exec.Execute(ctx, "CALL { MATCH (set:H) RETURN set ORDER BY set.v DESC LIMIT 1 } WITH set SET set.marked = true", nil)
				require.NoError(t, err)
				marked := n1521025Query(t, ctx, exec, "MATCH (n:H) WHERE n.marked = true RETURN n.v AS v")
				require.Equal(t, []int64{5}, marked)
			})
		})

		t.Run("flat return projection streamed reads", func(t *testing.T) {
			exec := n1521025Executor(t)
			for _, tc := range []struct {
				name  string
				query string
				want  []int64
			}{
				{"unwind limit", "UNWIND [3, 1, 2] AS set RETURN set LIMIT 1", []int64{3}},
				{"unwind skip", "UNWIND [3, 1, 2] AS set RETURN set SKIP 2", []int64{2}},
				{"unwind order", "UNWIND [3, 1, 2] AS set RETURN set ORDER BY set", []int64{1, 2, 3}},
				{"match skip", "MATCH (set:H) RETURN set SKIP 3", []int64{4, 2}},
				{"match order desc", "MATCH (set:H) RETURN set ORDER BY set.v DESC", []int64{5, 4, 3, 2, 1}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					require.Equalf(t, tc.want, n1521025Streamed(t, ctx, exec, tc.query), "query: %s", tc.query)
				})
			}
			for _, query := range []string{
				"MATCH (set:H) WHERE set.v > 0 RETURN set LIMIT 1",
				"MATCH (set:H {k: 1}) RETURN set LIMIT 1",
				"MATCH (a:H)-[:HT]->(set:H) RETURN set LIMIT 1",
			} {
				t.Run(query, func(t *testing.T) {
					require.Lenf(t, n1521025Streamed(t, ctx, exec, query), 1, "query: %s", query)
				})
			}
		})

		t.Run("sort by as", func(t *testing.T) {
			exec := n1521025Executor(t)
			for _, tc := range []struct {
				query string
				want  []int64
			}{
				{"UNWIND [3, 1, 2] AS as RETURN as AS r ORDER BY as", []int64{1, 2, 3}},
				{"UNWIND [3, 1, 2] AS as RETURN as AS r ORDER BY as ASC LIMIT 1", []int64{1}},
				{"UNWIND [1, 3, 2] AS as RETURN as AS r ORDER BY as DESC", []int64{3, 2, 1}},
				{"MATCH (n:H) RETURN n.v AS as ORDER BY as DESC LIMIT 1", []int64{5}},
				{"MATCH (as:H) RETURN as.v AS r ORDER BY as.v DESC", []int64{5, 4, 3, 2, 1}},
				{"MATCH (as:H) RETURN as.v AS r ORDER BY as.k, as.v DESC LIMIT 1", []int64{5}},
			} {
				require.Equalf(t, tc.want, n1521025Query(t, ctx, exec, tc.query), "query: %s", tc.query)
			}

			t.Run("subquery delete sorted as", func(t *testing.T) {
				exec := n1521025Executor(t)
				_, err := exec.Execute(ctx, "CALL { MATCH (as:H) RETURN as AS r ORDER BY as.v DESC LIMIT 1 } DETACH DELETE r", nil)
				require.NoError(t, err)
				require.Equal(t, []int64{1, 2, 3, 4}, n1521025Remaining(t, ctx, exec))
			})
			t.Run("subquery delete alias as", func(t *testing.T) {
				exec := n1521025Executor(t)
				_, err := exec.Execute(ctx, "CALL { MATCH (n:H) RETURN n, n.v AS as ORDER BY as DESC LIMIT 1 } DETACH DELETE n", nil)
				require.NoError(t, err)
				require.Equal(t, []int64{1, 2, 3, 4}, n1521025Remaining(t, ctx, exec))
			})
			t.Run("subquery delete alias as skip", func(t *testing.T) {
				exec := n1521025Executor(t)
				_, err := exec.Execute(ctx, "CALL { MATCH (n:H) RETURN n, n.v AS as ORDER BY as DESC SKIP 2 } DETACH DELETE n", nil)
				require.NoError(t, err)
				require.Equal(t, []int64{4, 5}, n1521025Remaining(t, ctx, exec))
			})
			t.Run("with sort by as stays right", func(t *testing.T) {
				exec := n1521025Executor(t)
				_, err := exec.Execute(ctx, "MATCH (n:H) WITH n, n.v AS as ORDER BY as DESC LIMIT 1 DETACH DELETE n", nil)
				require.NoError(t, err)
				require.Equal(t, []int64{1, 2, 3, 4}, n1521025Remaining(t, ctx, exec))
			})
		})
	})
}
