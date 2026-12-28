package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationReadAbortReconcilesPublicController(t *testing.T) {
	for _, control := range []string{"ROLLBACK", "COMMIT"} {
		t.Run(control, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
				"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})",
				"CREATE (:Counted {score:0})",
			})
			const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
			for _, query := range []string{held, "MATCH (n:Counted) SET n.score=5", "COMMIT"} {
				_, err := peer.Execute(ctx, query, nil)
				require.NoError(t, err)
			}
			_, err := writer.Execute(ctx, held, nil)
			require.NoError(t, err)
			native := writer.txContext.tx.(*storage.BadgerTransaction)
			_, err = writer.Execute(ctx, "MATCH (n:Counted) WHERE n.score>2 WITH count(n) AS total MATCH (m:Doc {id:'m'}) SET m.copy=total", nil)
			require.ErrorIs(t, err, storage.ErrConflict)
			require.True(t, native.MutationReadAborted(), "the actual comparison discarded staged writes")
			require.True(t, writer.txContext.storageRolledBack, "the public failure owner acknowledges that exact abort")
			_, err = writer.Execute(ctx, control, nil)
			if control == "ROLLBACK" {
				require.NoError(t, err, "client cleanup must not attempt a second native rollback")
			} else {
				require.Error(t, err, "ignoring certification failure must not publish")
				require.NotErrorIs(t, err, storage.ErrTransactionClosed, "cleanup must not mask the failed statement")
			}
			require.Nil(t, writer.txContext)
			result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN m.copy,t.taken", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(-1), int64(1)}}, result.Rows)
		})
	}
}

func TestMutationReadAbortDoesNotAcknowledgeOtherNativeEnds(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "manual_rollback"
		if committed {
			name = "committed"
		}
		t.Run(name, func(t *testing.T) {
			writer := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant"))
			_, err := writer.Execute(t.Context(), "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
			native := writer.txContext.tx.(*storage.BadgerTransaction)
			if committed {
				require.NoError(t, native.Commit())
			} else {
				require.NoError(t, native.Rollback())
			}
			require.False(t, native.MutationReadAborted())
			writer.failTransaction(t.Context(), storage.ErrConflict)
			require.False(t, writer.txContext.storageRolledBack, "generic closed status is not a read-abort receipt")
			_, err = writer.Execute(t.Context(), "ROLLBACK", nil)
			require.ErrorIs(t, err, storage.ErrTransactionClosed)
			require.Nil(t, writer.txContext)
		})
	}
}
