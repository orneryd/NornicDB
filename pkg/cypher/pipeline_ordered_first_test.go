package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestOrderedFirstProjectionPreservesStableGroupAndValueSelection(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec, _ := newUnitExecutor(t)
		for _, order := range []string{"row.position, row.id", "row.position DESC, row.id"} {
			params := map[string]interface{}{"rows": []interface{}{
				map[string]interface{}{"group": "middle", "position": 3, "id": "a", "value": "later"},
				map[string]interface{}{"group": "first", "position": 1, "id": "b"},
				map[string]interface{}{"group": "first", "position": 4, "id": "a", "value": "stable-first"},
				map[string]interface{}{"group": "first", "position": 4, "id": "a", "value": "stable-second"},
				map[string]interface{}{"group": "middle", "position": 2, "id": "b", "value": "earlier"},
				map[string]interface{}{"group": "all-null", "position": 5, "id": "a"},
				map[string]interface{}{"group": "null-key", "id": "c", "value": "nil sort key"},
				map[string]interface{}{"position": 6, "id": "d", "value": "nil grouping key"},
			}}
			prefix := "UNWIND $rows AS row WITH row, row.group AS g WITH g, row ORDER BY " + order
			suffix := " WITH g, collect(row.value)[0] AS value RETURN g, value"
			clauses, ok := pipelineClausesFor(t.Context(), prefix+suffix)
			require.True(t, ok)
			_, optimized := compileOrderedFirstProjection(t.Context(), clauses[2], clauses[3])
			require.True(t, optimized, "the grouped first-value shape must be admitted")
			actual, err := exec.Execute(t.Context(), prefix+suffix, params)
			require.NoError(t, err)
			control, err := exec.Execute(t.Context(), prefix+" SKIP 0"+suffix, params)
			require.NoError(t, err)
			require.Equal(t, control.Columns, actual.Columns)
			require.Equal(t, control.Rows, actual.Rows)
			require.Len(t, actual.Rows, 5)
			for _, row := range actual.Rows {
				if row[0] == "first" {
					require.Equal(t, "stable-first", row[1])
				}
			}
			empty, err := exec.Execute(t.Context(), prefix+suffix, map[string]interface{}{"rows": []interface{}{}})
			require.NoError(t, err)
			require.Empty(t, empty.Rows)
			require.Equal(t, []string{"g", "value"}, empty.Columns)
		}
	})
}

func TestOrderedFirstProjectionDeclinesUnsupportedPublicQueries(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec, _ := newUnitExecutor(t)
		for _, tc := range []struct {
			name, order, project string
			want                 [][]interface{}
		}{
			{"distinct", "row", "g, collect(DISTINCT row)[0] AS value", [][]interface{}{{"g", int64(1)}}},
			{"slice", "row", "g, collect(row)[0..2] AS value", [][]interface{}{{"g", []interface{}{int64(1), int64(1)}}}},
			{"full list", "row", "g, collect(row) AS value", [][]interface{}{{"g", []interface{}{int64(1), int64(1), int64(1)}}}},
			{"other aggregation", "row", "g, sum(row) AS value", [][]interface{}{{"g", int64(3)}}},
			{"skip", "row SKIP 3", "g, collect(row)[0] AS value", nil},
			{"limit", "row LIMIT 0", "g, collect(row)[0] AS value", nil},
			{"volatile ordering", "rand()", "g, collect(row)[0] AS value", [][]interface{}{{"g", int64(1)}}},
			{"no grouping", "row", "collect(row)[0] AS value", [][]interface{}{{int64(1)}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				projection := "g, value"
				if tc.name == "no grouping" {
					projection = "value"
				}
				query := "UNWIND [1, 1, 1] AS row WITH row, 'g' AS g WITH g, row ORDER BY " +
					tc.order + " WITH " + tc.project + " RETURN " + projection
				clauses, ok := pipelineClausesFor(t.Context(), query)
				require.True(t, ok)
				_, optimized := compileOrderedFirstProjection(t.Context(), clauses[2], clauses[3])
				require.False(t, optimized)
				result, err := exec.Execute(t.Context(), query, nil)
				require.NoError(t, err)
				require.Len(t, result.Rows, len(tc.want))
				if len(tc.want) > 0 {
					require.Equal(t, tc.want, result.Rows)
				}
			})
		}
	})
}

func TestOrderedFirstProjectionPreservesRuntimeBoundaries(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		t.Run("pinned snapshot and database namespace", func(t *testing.T) {
			const seed = "CREATE (:Topic {key:'primary'})-[:HAS]->(:Choice {value:$value, rank:1})"
			const read = "MATCH (topic:Topic)-[:HAS]->(choice:Choice) WITH topic, choice ORDER BY choice.rank " +
				"WITH topic, collect(choice.value)[0] AS first RETURN topic.key, first"
			base := newTestMemoryEngine(t)
			store := storage.NewNamespacedEngine(base, "first_public")
			other := NewStorageExecutor(storage.NewNamespacedEngine(base, "first_other"))
			peer, older := NewStorageExecutor(store), NewStorageExecutor(store)
			run := func(exec *StorageExecutor, query string, params map[string]interface{}) *ExecuteResult {
				t.Helper()
				result, err := exec.Execute(t.Context(), query, params)
				require.NoError(t, err)
				return result
			}
			run(peer, seed, map[string]interface{}{"value": "old"})
			run(other, seed, map[string]interface{}{"value": "other"})
			run(older, "BEGIN", nil)
			t.Cleanup(func() { _, _ = older.Execute(context.Background(), "ROLLBACK", nil) })
			require.Equal(t, [][]interface{}{{"primary", "old"}}, run(older, read, nil).Rows)
			run(peer, "MATCH (n:Choice) SET n.value = 'new'", nil)
			require.Equal(t, [][]interface{}{{"primary", "old"}}, run(older, read, nil).Rows)
			require.Equal(t, [][]interface{}{{"primary", "new"}}, run(peer, read, nil).Rows)
			require.Equal(t, [][]interface{}{{"primary", "other"}}, run(other, read, nil).Rows)
		})
		t.Run("memory limit and cancellation", func(t *testing.T) {
			resetTransactionMemory(t)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 8 << 10})
			exec := newTransactionMemoryExecutor(t)
			const read = "UNWIND range(0, $size) AS i WITH i ORDER BY i DESC " +
				"WITH i, collect(i)[0] AS first RETURN i, first"
			result, err := exec.Execute(t.Context(), read, map[string]interface{}{"size": int64(2500)})
			requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
			require.Nil(t, result)
			requirePoolsEmpty(t, "nornic")
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			result, err = exec.Execute(ctx, read, map[string]interface{}{"size": int64(1)})
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, result)
			control, err := exec.Execute(t.Context(), read, map[string]interface{}{"size": int64(1)})
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1), int64(1)}, {int64(0), int64(0)}}, control.Rows)
			requirePoolsEmpty(t, "nornic")
		})
	})
}
