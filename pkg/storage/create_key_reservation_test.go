package storage

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestCreateKeyReservationsShareAndRelease(t *testing.T) {
	for _, order := range []string{"first", "second"} {
		t.Run(order, func(t *testing.T) {
			engine, schema := newMergeKeyTestEngine(t)
			require.NoError(t, schema.AddConstraint(Constraint{Name: "u_other", Type: ConstraintUnique, Label: "U", Properties: []string{"other"}}))
			require.NoError(t, RefreshUniqueConstraintValuesForEngine(t.Context(), NewNamespacedEngine(engine, "test"), schema))
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			labels := []string{"U"}
			props := map[string]any{"k": int64(1), "other": "x"}
			first, second := beginMergeKeyTx(t, engine), beginMergeKeyTx(t, engine)
			for _, tx := range []*BadgerTransaction{first, second} {
				defer tx.Rollback()
				require.NoError(t, tx.PrepareCreateNode(ctx, labels, props))
				require.Len(t, tx.mergeKeyReleases, 2)
			}
			if order == "second" {
				first, second = second, first
			}
			first.ReleaseMergeKeys()
			first.ReleaseMergeKeys()
			waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 2)
			waiter := beginMergeKeyTx(t, engine)
			defer waiter.Rollback()
			waitCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- waiter.PrepareMergeNodeForWrite(waitCtx, labels, props) }()
			select {
			case <-waits:
			case err := <-done:
				t.Fatalf("second creator lost its reservation: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			stop()
			require.ErrorIs(t, <-done, context.Canceled)
			require.NoError(t, second.Rollback())
			require.NoError(t, waiter.PrepareMergeNodeForWrite(ctx, labels, props))
			require.Len(t, waiter.mergeKeyReleases, 2)
			require.NoError(t, waiter.Rollback())
			schema.uniqueConstraintCommitLocksMu.Lock()
			defer schema.uniqueConstraintCommitLocksMu.Unlock()
			require.Empty(t, schema.uniqueConstraintCommitLocks)
			require.Empty(t, schema.uniqueConstraintLockWaits)
		})
	}
}

// Waiting must not pin the gate a queued schema change needs before the
// creator can enter its commit. Take the real exclusive gate while parked.
func TestCreateKeyWaitLetsSchemaWriterEnter(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	creator, waiter := beginMergeKeyTx(t, engine), beginMergeKeyTx(t, engine)
	defer creator.Rollback()
	defer waiter.Rollback()
	labels, props := []string{"U"}, map[string]any{"k": int64(7)}
	require.NoError(t, creator.PrepareCreateNode(ctx, labels, props))
	id, err := creator.CreateNode(ctx, &Node{ID: "test:new", Labels: labels, Properties: props})
	require.NoError(t, err)
	waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 1)
	done := make(chan error, 1)
	go func() { done <- waiter.PrepareMergeNodeForWrite(ctx, labels, props) }()
	select {
	case <-waits:
	case err := <-done:
		t.Fatalf("did not wait: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, engine.writeBarrier.LockContext(ctx))
	engine.writeBarrier.Unlock()
	require.NoError(t, creator.Commit())
	require.NoError(t, <-done)
	got, err := waiter.GetNode(ctx, id)
	require.NoError(t, err)
	require.Equal(t, int64(7), got.Properties["k"])
}
