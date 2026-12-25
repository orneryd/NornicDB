package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-330: under the default parser, an apoc.periodic.iterate action that
// starts with SET or REMOVE was refused for every row by syntax admission even
// though the action is valid with the row's columns as parameters (and the
// ANTLR parser already accepted it). Every form must run and store its update.
func TestPeriodicIterateActionStartingWithSetOrRemove(t *testing.T) {
	forms := []struct {
		name    string
		iterate string
		action  string
		check   func(t *testing.T, properties map[string]interface{}, labels []string)
	}{
		{
			name:    "SET property",
			iterate: "MATCH (x:Doc {key:'one'}) RETURN x",
			action:  "SET x.flag = 1",
			check: func(t *testing.T, properties map[string]interface{}, _ []string) {
				require.Equal(t, int64(1), properties["flag"])
			},
		},
		{
			name:    "SET label",
			iterate: "MATCH (p:Doc {key:'one'}) RETURN p",
			action:  "SET p:Actor",
			check: func(t *testing.T, properties map[string]interface{}, labels []string) {
				require.Contains(t, labels, "Actor")
			},
		},
		{
			name:    "REMOVE property",
			iterate: "MATCH (x:Doc {key:'one'}) RETURN x",
			action:  "REMOVE x.body",
			check: func(t *testing.T, properties map[string]interface{}, _ []string) {
				_, present := properties["body"]
				require.False(t, present, "REMOVE x.body leaves body absent")
			},
		},
		{
			name:    "SET property through path expression",
			iterate: "MATCH p=(d:Doc {key:'one'}) RETURN nodes(p)[0] AS x",
			action:  "SET x.flag = 1",
			check: func(t *testing.T, properties map[string]interface{}, _ []string) {
				require.Equal(t, int64(1), properties["flag"])
			},
		},
		{
			name:    "SET property through coalesce expression",
			iterate: "MATCH (d:Doc {key:'one'}) WITH d AS end RETURN coalesce(end, null) AS x",
			action:  "SET x.flag = 1",
			check: func(t *testing.T, properties map[string]interface{}, _ []string) {
				require.Equal(t, int64(1), properties["flag"])
			},
		},
	}

	forEachParser(t, func(t *testing.T) {
		for _, form := range forms {
			t.Run(form.name, func(t *testing.T) {
				ctx := context.Background()
				store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "periodic_action")
				exec := NewStorageExecutor(store)
				_, err := exec.Execute(ctx, "CREATE (:Doc {key:'one', body:'b1'}), (:Doc {key:'two', body:'b2'})", nil)
				require.NoError(t, err)

				result, err := exec.Execute(ctx,
					`CALL apoc.periodic.iterate("`+form.iterate+`", "`+form.action+`", {batchSize: 10}) `+
						`YIELD batches, total, committedOperations, failedOperations, failedBatches, errorMessages `+
						`RETURN batches, total, committedOperations, failedOperations, failedBatches, errorMessages`, nil)
				require.NoError(t, err)
				require.Len(t, result.Rows, 1)
				observed := make(map[string]interface{}, len(result.Columns))
				for i, column := range result.Columns {
					observed[column] = result.Rows[0][i]
				}
				require.Equal(t, int64(1), observed["batches"])
				require.Equal(t, int64(1), observed["total"])
				require.Equal(t, int64(1), observed["committedOperations"])
				require.Equal(t, int64(0), observed["failedOperations"])
				require.Equal(t, int64(0), observed["failedBatches"])
				require.Equal(t, map[string]interface{}{}, observed["errorMessages"])

				nodes, err := store.GetNodesByLabel(ctx, "Doc")
				require.NoError(t, err)
				var updated *storage.Node
				for _, node := range nodes {
					if node.Properties["key"] == "one" {
						updated = node
					}
				}
				require.NotNil(t, updated)
				form.check(t, updated.Properties, updated.Labels)
				if form.action != "REMOVE x.body" {
					require.Equal(t, "b1", updated.Properties["body"])
				}
			})
		}
	})
}

// N152-373: a division by zero in one batch is a failed batch reported in the
// APOC summary, not a failure of the whole call; the batch rolls back while
// other batches commit. The constraint-failure control lives in
// TestApocPeriodicIterateReportsFailedBatchMessages.
func TestPeriodicIterateCountsArithmeticBatchFailures(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		t.Run("one failing batch and one committed batch", func(t *testing.T) {
			ctx := context.Background()
			exec := newAsyncStackTestExecutor(t)
			result, err := exec.Execute(ctx, `CALL apoc.periodic.iterate(
				'UNWIND [0, 1] AS i RETURN i',
				'CREATE (:FuPI {v: 1 / i})',
				{batchSize: 1})
				YIELD batches, total, committedOperations, failedOperations, failedBatches, errorMessages
				RETURN batches, total, committedOperations, failedOperations, failedBatches, errorMessages`, nil)
			require.NoError(t, err, "a failed batch is reported in the summary, not as a call error")
			require.Len(t, result.Rows, 1)
			observed := make(map[string]interface{}, len(result.Columns))
			for i, column := range result.Columns {
				observed[column] = result.Rows[0][i]
			}
			require.Equal(t, int64(2), observed["batches"])
			require.Equal(t, int64(2), observed["total"])
			require.Equal(t, int64(1), observed["committedOperations"])
			require.Equal(t, int64(1), observed["failedOperations"])
			require.Equal(t, int64(1), observed["failedBatches"])
			messages, ok := observed["errorMessages"].(map[string]interface{})
			require.True(t, ok, "errorMessages is %T", observed["errorMessages"])
			require.Len(t, messages, 1)
			for message, count := range messages {
				require.Contains(t, message, "/ by zero")
				require.Equal(t, int64(1), count)
			}
			stored, err := exec.Execute(ctx, "MATCH (n:FuPI) RETURN count(n) AS c", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, stored.Rows)
		})

		t.Run("every batch fails", func(t *testing.T) {
			ctx := context.Background()
			exec := newAsyncStackTestExecutor(t)
			result, err := exec.Execute(ctx, `CALL apoc.periodic.iterate(
				'UNWIND [1, 2] AS i RETURN i',
				'CREATE (:ProcessedItem {v: i / 0})',
				{batchSize: 1})
				YIELD batches, committedOperations, failedOperations, failedBatches, errorMessages
				RETURN batches, committedOperations, failedOperations, failedBatches, errorMessages`, nil)
			require.NoError(t, err)
			require.Len(t, result.Rows, 1)
			observed := make(map[string]interface{}, len(result.Columns))
			for i, column := range result.Columns {
				observed[column] = result.Rows[0][i]
			}
			require.Equal(t, int64(2), observed["batches"])
			require.Equal(t, int64(0), observed["committedOperations"])
			require.Equal(t, int64(2), observed["failedOperations"])
			require.Equal(t, int64(2), observed["failedBatches"])
			messages, ok := observed["errorMessages"].(map[string]interface{})
			require.True(t, ok, "errorMessages is %T", observed["errorMessages"])
			require.NotEmpty(t, messages)
			stored, err := exec.Execute(ctx, "MATCH (n:ProcessedItem) RETURN count(n) AS c", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, stored.Rows)
		})

		t.Run("failed batch rolls back every row it staged", func(t *testing.T) {
			ctx := context.Background()
			exec := newAsyncStackTestExecutor(t)
			result, err := exec.Execute(ctx, `CALL apoc.periodic.iterate(
				'UNWIND [1, 0, 2] AS i RETURN i',
				'CREATE (:PartialBatch {i: i, v: 1 / i})',
				{batchSize: 2})
				YIELD batches, committedOperations, failedOperations, failedBatches
				RETURN batches, committedOperations, failedOperations, failedBatches`, nil)
			require.NoError(t, err)
			require.Len(t, result.Rows, 1)
			require.Equal(t, []interface{}{int64(2), int64(1), int64(2), int64(1)}, result.Rows[0])

			remaining, err := exec.Execute(ctx, "MATCH (n:PartialBatch) RETURN n.i AS i ORDER BY i", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(2)}}, remaining.Rows,
				"the failed batch must not commit its first row; the later batch commits")
		})
	})
}

// Cancellation still ends the call with the cancellation error instead of
// being reported as a failed batch once batch expression failures are counted.
func TestPeriodicIterateCancellationRemainsCallError(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		exec := newAsyncStackTestExecutor(t)
		scopeProcedureRegistration(t, "periodicregress.cancel", userProcedureTable)
		require.NoError(t, RegisterUserProcedure(ProcedureSpec{
			Name: "periodicregress.cancel", Mode: ProcedureModeRead,
			Returns: []ProcedureColumn{{Name: "v", Type: "INTEGER"}},
		}, func(context.Context, *StorageExecutor, string, []interface{}) (*ExecuteResult, error) {
			cancel()
			return nil, context.Canceled
		}))
		_, err := exec.Execute(ctx,
			"CALL apoc.periodic.iterate('UNWIND [1, 2] AS i RETURN i', "+
				"'CALL periodicregress.cancel() YIELD v RETURN v', {batchSize: 1}) "+
				"YIELD failedBatches RETURN failedBatches", nil)
		require.ErrorIs(t, err, context.Canceled)
	})
}
