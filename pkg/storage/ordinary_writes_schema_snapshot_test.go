package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// N152-926 ordinary-write case, at the storage layer where the three waits
// meet:
//
//   - a prepared ordinary write (the server's database manager prepares a
//     transaction before submitting it) holds the store's write barrier shared
//     from publication start until its journal acceptance;
//   - an autocommit schema statement takes the WAL mutation admission (the
//     barrier between writes and snapshots) before waiting for the store's
//     exclusive write barrier;
//   - a recovery snapshot waits for the WAL mutation admission exclusively and,
//     while it waits, admits no new reader.
//
// The prepared write's submission waits for the WAL mutation admission, so
// while the snapshot is queued nothing releases the write barrier the schema
// statement waits for. No test may leave the store in that cycle.

type ordinaryWriteSnapshotWait struct {
	lock any
	ctx  context.Context
}

type ordinaryWriteSubmitOutcome struct {
	receipt *CommitReceipt
	err     error
}

// newOrdinaryWriteSnapshotFixture returns a Badger store behind the production
// WAL decorator, with no write-behind buffer, and a private snapshot directory.
// acceptedCloseFixture owns WAL enablement and store cleanup.
func newOrdinaryWriteSnapshotFixture(t *testing.T) (*BadgerEngine, *WALEngine) {
	t.Helper()
	base, _, owner, _ := acceptedCloseFixture(t)
	owner.snapshotDir = t.TempDir()
	return base, owner
}

func setOrdinaryWriteWaitObserver(t *testing.T, owner *WALEngine, base *BadgerEngine) <-chan ordinaryWriteSnapshotWait {
	t.Helper()
	waits := make(chan ordinaryWriteSnapshotWait, 32)
	restore := setAdmissionWaitObserver(func(lock any, waitCtx context.Context) {
		if lock != any(&owner.mutationMu) && lock != any(&base.writeBarrier) {
			return
		}
		select {
		case waits <- ordinaryWriteSnapshotWait{lock: lock, ctx: waitCtx}:
		default:
		}
	})
	t.Cleanup(restore)
	return waits
}

func awaitOrdinaryWriteWait(t *testing.T, waits <-chan ordinaryWriteSnapshotWait, lock any, waitCtx context.Context) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case wait := <-waits:
			if wait.lock == lock && wait.ctx == waitCtx {
				return
			}
		case <-timer.C:
			t.Fatalf("operation never blocked on the expected admission %T", lock)
		}
	}
}

// preparedOrdinaryWrite stages one ordinary node write on the store and runs
// it to the prepared hand-off where the server's manager submits it. The
// returned transaction's publication is parked holding the store's write
// barrier shared. Its cleanup releases that hold if the test ends first.
func preparedOrdinaryWrite(t *testing.T, owner *WALEngine, base *BadgerEngine) *PreparedEntityCommit {
	t.Helper()
	ctx := t.Context()
	tx, err := owner.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	_, err = tx.CreateNode(ctx, &Node{
		ID:         "test:ordinary-write",
		Labels:     []string{"Item"},
		Properties: map[string]any{"k": int64(1)},
	})
	require.NoError(t, err)
	prepared, err := tx.PrepareEntityCommit(context.Background(), EntityCommitRequest{LogicalID: tx.ID})
	require.NoError(t, err)
	t.Cleanup(prepared.Abort)
	require.False(t, base.writeBarrier.TryLock(), "the prepared ordinary write must hold the store write barrier shared")
	require.True(t, base.writeBarrier.TryRLock(), "the prepared ordinary write's barrier hold is shared")
	base.writeBarrier.RUnlock()
	return prepared
}

// TestOrdinaryPreparedWriteBesideSchemaStatementWithoutSnapshotCommits is the
// control for the snapshot case: without a queued recovery snapshot the
// prepared ordinary write takes the shared journal admission beside the schema
// statement's shared admission, commits, releases the store write barrier, and
// lets the schema statement begin.
func TestOrdinaryPreparedWriteBesideSchemaStatementWithoutSnapshotCommits(t *testing.T) {
	exercisePreparedWriteBesideSchema(t, false)
}

// TestOrdinaryPreparedWriteBesideSchemaStatementAndSnapshotDoesNotDeadlock
// forms the complete N152-926 ordinary-write cycle and requires it to end with
// the ordinary write committed, the snapshot completed, and the schema
// statement begun.
func TestOrdinaryPreparedWriteBesideSchemaStatementAndSnapshotDoesNotDeadlock(t *testing.T) {
	exercisePreparedWriteBesideSchema(t, true)
}

func exercisePreparedWriteBesideSchema(t *testing.T, queueSnapshot bool) {
	t.Helper()
	base, owner := newOrdinaryWriteSnapshotFixture(t)
	ctx := t.Context()
	schema := owner.GetSchemaForNamespace("test")
	prepared := preparedOrdinaryWrite(t, owner, base)
	waits := setOrdinaryWriteWaitObserver(t, owner, base)

	schemaCtx, cancelSchema := context.WithCancel(ctx)
	snapshotCtx, cancelSnapshot := context.WithCancel(ctx)
	submitCtx, cancelSubmit := context.WithCancel(ctx)
	schemaDone := make(chan error, 1)
	snapshotDone := make(chan error, 1)
	submitDone := make(chan ordinaryWriteSubmitOutcome, 1)
	schemaStarted, snapshotStarted, submitStarted := false, false, false
	t.Cleanup(func() {
		// Cancel every waiter first so the snapshot and schema statement never
		// remain queued, then join the workers. preparedOrdinaryWrite's own
		// cleanup releases the parked publication's barrier hold afterwards.
		cancelSchema()
		cancelSnapshot()
		cancelSubmit()
		if schemaStarted {
			select {
			case <-schemaDone:
			case <-time.After(5 * time.Second):
				t.Error("schema statement worker did not stop")
			}
		}
		if snapshotStarted {
			select {
			case <-snapshotDone:
			case <-time.After(5 * time.Second):
				t.Error("snapshot worker did not stop")
			}
		}
		if submitStarted {
			select {
			case <-submitDone:
			case <-time.After(5 * time.Second):
				t.Error("ordinary write submission worker did not stop")
			}
		}
	})

	schemaStarted = true
	go func() {
		tx, err := schema.BeginSchemaTransaction(schemaCtx, owner.BeginTransaction)
		if tx != nil {
			_ = tx.Rollback()
		}
		schemaDone <- err
	}()
	// The schema statement owns the journal's shared admission and waits for
	// the store's exclusive write barrier held by the prepared ordinary write.
	awaitOrdinaryWriteWait(t, waits, any(&base.writeBarrier), schemaCtx)

	if queueSnapshot {
		snapshotStarted = true
		go func() {
			snapshotDone <- owner.createSnapshotAndCompact(snapshotCtx, saveCompactionSnapshot)
		}()
		// The recovery snapshot queues for the journal's exclusive admission
		// while the ordinary write keeps the share its preparation already took.
		awaitOrdinaryWriteWait(t, waits, any(&owner.mutationMu), snapshotCtx)

	}
	submitStarted = true
	go func() {
		receipt, err := owner.SubmitEntityCommit(submitCtx, prepared, nil)
		submitDone <- ordinaryWriteSubmitOutcome{receipt: receipt, err: err}
	}()

	var submitted ordinaryWriteSubmitOutcome
	select {
	case submitted = <-submitDone:
		submitStarted = false
	case <-time.After(3 * time.Second):
		t.Fatalf("ordinary prepared write stalled behind schema admission (queued snapshot = %t)", queueSnapshot)
	}
	require.NoError(t, submitted.err)
	outcomeCtx, cancelOutcome := context.WithTimeout(ctx, 5*time.Second)
	defer cancelOutcome()
	require.NoError(t, submitted.receipt.Wait(outcomeCtx))
	require.Equal(t, CommitApplied, submitted.receipt.Outcome().State)

	if queueSnapshot {
		select {
		case err := <-snapshotDone:
			snapshotStarted = false
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("recovery snapshot did not complete after the ordinary write released its admission")
		}
	}
	select {
	case err := <-schemaDone:
		schemaStarted = false
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("schema statement did not begin after the ordinary write and snapshot released their holds")
	}
}

func TestOrdinaryPreparedWriteReleasesOnDiscard(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "journal", true: "managed"}[managed], func(t *testing.T) {
			base, owner := newOrdinaryWriteSnapshotFixture(t)
			ctx := t.Context()
			var prepared *PreparedEntityCommit
			if managed {
				tx, err := base.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, tx.SetNamespace("test"))
				_, err = tx.CreateNode(ctx, &Node{ID: "test:discard", Labels: []string{"Item"}})
				require.NoError(t, err)
				route, found := EntityCommitSubmitterFor(owner)
				require.True(t, found)
				prepared, err = route.PrepareEntityCommit(ctx, tx, EntityCommitRequest{LogicalID: tx.ID})
				require.NoError(t, err)
				t.Cleanup(prepared.Abort)
			} else {
				prepared = preparedOrdinaryWrite(t, owner, base)
			}
			if owner.mutationMu.TryLock() {
				owner.mutationMu.Unlock()
				t.Fatal("prepared transaction has no journal admission")
			}
			if managed {
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				_, err := owner.SubmitEntityCommit(canceled, prepared, nil)
				require.ErrorIs(t, err, context.Canceled)
			}
			prepared.Abort()
			require.True(t, owner.mutationMu.TryLock())
			owner.mutationMu.Unlock()
			require.True(t, base.writeBarrier.TryLock())
			base.writeBarrier.Unlock()
		})
	}
}
