// Embedded Go public participant authority: outward participant values are
// owned snapshots. Mutating one cannot change the coordinator's admitted work,
// lifecycle state, write exclusion or terminal outcome.
package fabric_test

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/fabric"
	"github.com/stretchr/testify/require"
)

func TestFabricParticipantAdmissionReturnsOwnedSnapshot(t *testing.T) {
	for _, route := range []string{"first", "existing", "snapshot"} {
		t.Run(route, func(t *testing.T) {
			tx := fabric.NewFabricTransaction("owned-admission")
			sub, err := tx.GetOrOpen("writer", true)
			require.NoError(t, err)
			if route == "existing" {
				sub, err = tx.GetOrOpen("writer", true)
				require.NoError(t, err)
			}
			if route == "snapshot" {
				sub = tx.SubTransactions()["writer"]
			}
			sub.State, sub.CommitOutcome, sub.CleanupState = "committed", "committed", "spoiled"
			sub.ShardName, sub.IsWrite = "spoof", false
			primary := errors.New("actual participant commit failed")
			calls := 0
			err = tx.Commit(
				fabric.TerminalContexts{Commit: t.Context(), Cleanup: context.WithoutCancel(t.Context())},
				func(_ context.Context, actual *fabric.SubTransaction) error {
					calls++
					require.Equal(t, "writer", actual.ShardName)
					require.True(t, actual.IsWrite)
					return primary
				},
				func(_ context.Context, actual *fabric.SubTransaction) error {
					require.Equal(t, "writer", actual.ShardName)
					return nil
				},
			)
			require.ErrorIs(t, err, primary, "caller mutation must not suppress the actual completion")
			require.Equal(t, 1, calls)
			require.Equal(t, "rolledback", tx.State())
			actual := tx.SubTransactions()["writer"]
			require.Equal(t, "writer", actual.ShardName)
			require.Equal(t, "rolledback", actual.State)
		})
	}
}

func TestFabricParticipantCallbackReturnsOwnedSnapshot(t *testing.T) {
	for _, operation := range []string{"commit", "rollback"} {
		t.Run(operation, func(t *testing.T) {
			tx := fabric.NewFabricTransaction("owned-callback")
			_, err := tx.GetOrOpen("writer", true)
			require.NoError(t, err)
			var delivered *fabric.SubTransaction
			callback := func(_ context.Context, sub *fabric.SubTransaction) error {
				delivered = sub
				return nil
			}
			expected := "committed"
			if operation == "commit" {
				err = tx.Commit(fabric.TerminalContexts{Commit: t.Context(), Cleanup: context.WithoutCancel(t.Context())}, callback, nil)
			} else {
				expected = "rolledback"
				err = tx.Rollback(context.WithoutCancel(t.Context()), callback)
			}
			require.NoError(t, err)
			require.NotNil(t, delivered)
			// Sequential reuse after the callback and public completion returned.
			delivered.State, delivered.CommitOutcome, delivered.ShardName, delivered.IsWrite = "spoof", "spoof", "spoof", false
			actual := tx.SubTransactions()["writer"]
			require.Equal(t, "writer", actual.ShardName)
			require.Equal(t, expected, actual.State)
			require.True(t, actual.IsWrite)
			require.Equal(t, expected, tx.State())
		})
	}
}

func TestFabricParticipantContextOwnsState(t *testing.T) {
	for _, route := range []string{"admission", "delivery"} {
		t.Run(route, func(t *testing.T) {
			supplied := &fabric.SubTransaction{ShardName: "writer", IsWrite: true, State: "open"}
			ctx := fabric.WithSubTransaction(context.Background(), supplied)
			borrowed := supplied
			if route == "delivery" {
				var ok bool
				borrowed, ok = fabric.SubTransactionFromContext(ctx)
				require.True(t, ok)
			}
			borrowed.ShardName, borrowed.State, borrowed.IsWrite = "spoof", "committed", false
			actual, ok := fabric.SubTransactionFromContext(ctx)
			require.True(t, ok)
			require.Equal(t, "writer", actual.ShardName)
			require.Equal(t, "open", actual.State)
			require.True(t, actual.IsWrite)
		})
	}
}

func TestFabricParticipantSnapshotsPreserveUpgradeAndExclusion(t *testing.T) {
	tx := fabric.NewFabricTransaction("owned-upgrade")
	admitted, err := tx.GetOrOpen("writer", false)
	require.NoError(t, err)
	require.False(t, admitted.IsWrite)
	admitted.IsWrite = true
	require.False(t, tx.SubTransactions()["writer"].IsWrite, "mutating a snapshot must not claim the writer")
	claimed, err := tx.GetOrOpen("writer", true)
	require.NoError(t, err)
	require.True(t, claimed.IsWrite)
	require.Equal(t, "writer", tx.WriteShard())
	claimed.IsWrite = false
	require.True(t, tx.SubTransactions()["writer"].IsWrite, "mutating a snapshot must not release the claimed writer")
	reentered, err := tx.GetOrOpen("writer", false)
	require.NoError(t, err)
	require.True(t, reentered.IsWrite, "reentry observes the current upgraded participant")
	_, err = tx.GetOrOpen("other", true)
	require.ErrorIs(t, err, fabric.ErrSecondWriteShard)
	commits := 0
	require.NoError(t, tx.Commit(
		fabric.TerminalContexts{Commit: t.Context(), Cleanup: context.WithoutCancel(t.Context())},
		func(_ context.Context, actual *fabric.SubTransaction) error {
			commits++
			require.Equal(t, "writer", actual.ShardName)
			require.True(t, actual.IsWrite)
			return nil
		},
		nil,
	))
	require.Equal(t, 1, commits)
	require.Equal(t, "committed", tx.State())
}

func TestFabricParticipantCallbackMutationDoesNotChangeTerminalDispatch(t *testing.T) {
	tx := fabric.NewFabricTransaction("owned-dispatch")
	_, err := tx.GetOrOpen("reader", false)
	require.NoError(t, err)
	_, err = tx.GetOrOpen("writer", true)
	require.NoError(t, err)
	failure := errors.New("writer rejected")
	var order []string
	require.NoError(t, tx.BindParticipantCallbacks("reader", fabric.ParticipantCallbacks{
		Commit: func(_ context.Context, sub *fabric.SubTransaction) error {
			order = append(order, "reader-commit")
			sub.ShardName = "spoof"
			sub.IsWrite = true
			return nil
		},
		Rollback: func(context.Context, *fabric.SubTransaction) error {
			t.Fatal("a committed reader must not be rolled back")
			return nil
		},
	}))
	require.NoError(t, tx.BindParticipantCallbacks("writer", fabric.ParticipantCallbacks{
		Commit: func(_ context.Context, sub *fabric.SubTransaction) error {
			order = append(order, "writer-commit")
			require.Equal(t, "writer", sub.ShardName)
			require.True(t, sub.IsWrite)
			return failure
		},
		Rollback: func(_ context.Context, sub *fabric.SubTransaction) error {
			order = append(order, "writer-rollback")
			require.Equal(t, "writer", sub.ShardName)
			require.True(t, sub.IsWrite)
			return nil
		},
	}))
	err = tx.Commit(fabric.TerminalContexts{Commit: t.Context(), Cleanup: context.WithoutCancel(t.Context())}, nil, nil)
	require.ErrorIs(t, err, failure)
	require.Equal(t, []string{"reader-commit", "writer-commit", "writer-rollback"}, order)
	require.Equal(t, "rolledback", tx.State())
	subs := tx.SubTransactions()
	require.Equal(t, "reader", subs["reader"].ShardName)
	require.Equal(t, "committed", subs["reader"].State)
	require.Equal(t, "writer", subs["writer"].ShardName)
	require.Equal(t, "rolledback", subs["writer"].State)
}
