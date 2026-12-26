package storage

import (
	"context"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// newSchemaSnapshotOwner builds the store S58 needs: a write-behind Badger
// engine, its journal, and the WAL decorator both an autocommit schema
// statement and an automatic snapshot run through. The seed node advances the
// journal past the decorator's initial compaction baseline, so a snapshot
// performs the flush this issue is about instead of nothing to do.
func newSchemaSnapshotOwner(t *testing.T) (*WALEngine, *BadgerEngine) {
	t.Helper()
	t.Cleanup(config.WithWALEnabled())
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{
		DataDir:             t.TempDir(),
		WriteBehind:         true,
		WriteBehindInterval: 10 * time.Millisecond,
	}))
	require.NoError(t, err)
	fixtureowner.OwnChecked(t, engine)
	wal, err := NewWAL(t.TempDir(), nil)
	require.NoError(t, err)
	fixtureowner.OwnChecked(t, wal)
	owner := fixtureowner.OwnChecked(t, NewWALEngine(engine, wal))
	owner.snapshotDir = t.TempDir()
	_, err = owner.CreateNode(t.Context(), &Node{ID: "s58:seed", Properties: map[string]any{"k": int64(1)}})
	require.NoError(t, err)
	return owner, engine
}

// stageSchemaIndex makes tx a schema statement that publishes one index, the
// statement shape whose commit journals under the WAL mutation admission.
func stageSchemaIndex(t *testing.T, tx *BadgerTransaction, namespace, name string) {
	t.Helper()
	require.NoError(t, tx.SetNamespace(namespace))
	view, err := tx.Schema(OrdinarySchemaChanges)
	require.NoError(t, err)
	require.NoError(t, view.AddPropertyIndex(name, "Item", []string{"k"}))
	require.NoError(t, tx.StageSchemaChanges())
}

// startJournalAdmissionProbe runs an operation and reports which of the
// journal mutation or storage lifecycle admissions it waits on first.
func startJournalAdmissionProbe(t *testing.T, owner *WALEngine, engine *BadgerEngine, run func() error) (<-chan error, <-chan any) {
	t.Helper()
	blocked := make(chan any, 4)
	restore := setAdmissionWaitObserver(func(blockedBy any, _ context.Context) {
		if blockedBy == &owner.mutationMu || blockedBy == &engine.writeBarrier {
			select {
			case blocked <- blockedBy:
			default:
			}
		}
	})
	t.Cleanup(restore)
	done := make(chan error, 1)
	go func() {
		done <- run()
	}()
	return done, blocked
}

// awaitSnapshotAdmission waits for the snapshot to block and returns the
// admission it blocked on.
func awaitSnapshotAdmission(t *testing.T, done <-chan error, blocked <-chan any) any {
	t.Helper()
	select {
	case blockedBy := <-blocked:
		return blockedBy
	case err := <-done:
		t.Fatalf("the snapshot completed instead of waiting for the schema statement: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the snapshot never reached an admission the statement holds")
	}
	return nil
}

// awaitSnapshotCompletion joins a snapshot the test released.
func awaitSnapshotCompletion(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the snapshot did not complete after the schema statement finished")
	}
}

// TestSchemaStatementJournalAdmissionOrder pins S58's lock order: an
// autocommit schema statement takes the journal mutation admission before the
// engine's exclusive lifecycle write barrier, holds it until its terminal
// outcome, and an ordinary begin takes none.
func TestSchemaStatementJournalAdmissionOrder(t *testing.T) {
	owner, engine := newSchemaSnapshotOwner(t)
	ctx := t.Context()

	ordinary, err := owner.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.True(t, owner.mutationMu.TryLock(), "an ordinary begin takes no journal admission")
	owner.mutationMu.Unlock()
	require.NoError(t, ordinary.Rollback())

	schema := owner.GetSchemaForNamespace("s58")
	tx, err := schema.BeginSchemaTransaction(ctx, owner.BeginTransaction)
	require.NoError(t, err)
	require.NotNil(t, tx.walMutationAdmission, "a schema begin must own the journal admission")
	require.False(t, owner.mutationMu.TryLock(), "the journal admission is held from begin")
	require.False(t, engine.writeBarrier.TryLock(), "the schema statement still owns the exclusive barrier")

	require.NoError(t, tx.Rollback())
	require.True(t, owner.mutationMu.TryLock(), "rollback must release the begin's journal admission once")
	owner.mutationMu.Unlock()
	require.True(t, engine.writeBarrier.TryLock(), "rollback must release the begin's exclusive lease once")
	engine.writeBarrier.Unlock()
}

// TestSchemaStatementBeginFailureReleasesJournalAdmission pins that a refused
// begin keeps neither the journal admission nor the engine's exclusive lease.
func TestSchemaStatementBeginFailureReleasesJournalAdmission(t *testing.T) {
	owner, engine := newSchemaSnapshotOwner(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	tx, err := owner.BeginTransaction(ctx, AutocommitSchemaBegin)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, tx)
	require.True(t, owner.mutationMu.TryLock(), "a refused begin must not retain the journal admission")
	owner.mutationMu.Unlock()
	require.True(t, engine.writeBarrier.TryLock())
	engine.writeBarrier.Unlock()
}

// TestSchemaStatementSnapshotOverlapDoesNotDeadlock reproduces S58's cycle at
// the storage layer: the snapshot waits on the mutation admission the schema
// statement took at begin (not on the write barrier the statement holds), and
// the statement's own journal commit reuses that admission instead of waiting
// for a second one behind the queued snapshot.
func TestSchemaStatementSnapshotOverlapDoesNotDeadlock(t *testing.T) {
	owner, engine := newSchemaSnapshotOwner(t)
	ctx := t.Context()

	schema := owner.GetSchemaForNamespace("s58")
	tx, err := schema.BeginSchemaTransaction(ctx, owner.BeginTransaction)
	require.NoError(t, err)
	stageSchemaIndex(t, tx, "s58", "s58_snapshot_overlap")

	snapshotDone, blocked := startJournalAdmissionProbe(t, owner, engine, func() error {
		return owner.createSnapshotAndCompact(ctx, saveCompactionSnapshot)
	})
	require.Equal(t, any(&owner.mutationMu), awaitSnapshotAdmission(t, snapshotDone, blocked),
		"the snapshot must wait on the mutation admission the statement holds, not on its exclusive barrier")

	commitCtx, cancelCommit := context.WithTimeout(ctx, 10*time.Second)
	defer cancelCommit()
	require.NoError(t, owner.CommitTransaction(commitCtx, tx), "the statement's commit must not wait behind the queued snapshot")
	// Commit releases the admission to a queued snapshot, which may
	// already hold it by the time CommitTransaction returns.
	awaitSnapshotCompletion(t, snapshotDone)
	require.True(t, owner.mutationMu.TryLock(), "the commit must release the begin's journal admission once")
	owner.mutationMu.Unlock()
}

// TestSchemaStatementSnapshotOverlapRollbackDoesNotDeadlock is the rollback
// terminal of the same cycle: a statement that publishes nothing still ends its
// admission so the queued snapshot completes.
func TestSchemaStatementSnapshotOverlapRollbackDoesNotDeadlock(t *testing.T) {
	owner, engine := newSchemaSnapshotOwner(t)
	ctx := t.Context()

	schema := owner.GetSchemaForNamespace("s58")
	tx, err := schema.BeginSchemaTransaction(ctx, owner.BeginTransaction)
	require.NoError(t, err)
	stageSchemaIndex(t, tx, "s58", "s58_snapshot_rollback")

	snapshotDone, blocked := startJournalAdmissionProbe(t, owner, engine, func() error {
		return owner.createSnapshotAndCompact(ctx, saveCompactionSnapshot)
	})
	require.Equal(t, any(&owner.mutationMu), awaitSnapshotAdmission(t, snapshotDone, blocked),
		"the snapshot must wait on the mutation admission the statement holds, not on its exclusive barrier")

	require.NoError(t, tx.Rollback())
	awaitSnapshotCompletion(t, snapshotDone)
}

func TestSchemaPublicationRequestsDurableMetadata(t *testing.T) {
	// Both the statement and direct SchemaManager persist path supply a
	// schema journal even for a store with the external WAL switched off.
	cw := &commitWriter{publishKeys: []any{namespaceWriteKey("docs")}}
	require.False(t, cw.publication().syncMetadata)
	cw.schemaJournal = &SnapshotSchema{Namespace: "docs"}
	require.True(t, cw.publication().syncMetadata, "schema needs the exclusive metadata sync before acknowledgement")
}

// Exercise both schema publication owners with a shared commit already in
// flight. An ordinary write could join it, but a schema change must wait for
// the exclusive metadata durability barrier.
func TestSchemaStatementWaitsForDurablePublication(t *testing.T) {
	for _, mode := range []string{"direct", "implicit"} {
		t.Run(mode, func(t *testing.T) {
			owner, engine := newSchemaSnapshotOwner(t)
			ctx := t.Context()
			require.NoError(t, engine.FlushWriteBehind(ctx))
			schema := owner.GetSchemaForNamespace("s58")
			commit := func() error { return schema.AddPropertyIndex("direct", "Item", []string{"k"}) }
			if mode == "implicit" {
				tx, err := schema.BeginSchemaTransaction(ctx, owner.BeginTransaction)
				require.NoError(t, err)
				stageSchemaIndex(t, tx, "s58", "implicit")
				commit = func() error { return owner.CommitTransaction(ctx, tx) }
			}
			gate := &engine.db.commitGate
			waiting := make(chan struct{}, 1)
			defer setAdmissionWaitObserver(func(lock any, _ context.Context) {
				if lock == gate {
					select {
					case waiting <- struct{}{}:
					default:
					}
				}
			})()
			done := make(chan error, 1)
			gate.RLock()
			go func() { done <- commit() }()
			select {
			case <-waiting:
				gate.RUnlock()
				awaitSnapshotCompletion(t, done)
			case err := <-done:
				gate.RUnlock()
				t.Fatalf("schema publication skipped exclusive commit admission: %v", err)
			case <-time.After(30 * time.Second):
				gate.RUnlock()
				t.Fatal("schema publication did not reach commit admission")
			}
		})
	}
}

// Managed committers call PublishCommit directly. An online build must be
// able to release its WAL lease and later take it before the write barrier,
// even when exclusive WAL maintenance gets the gate in between.
func TestOnlineNodeIndexReacquiresWALBeforeWriteBarrier(t *testing.T) {
	owner, engine := newSchemaSnapshotOwner(t)
	ctx, cancel := context.WithTimeout(t.Context(), schemaDDLJoinBudget)
	defer cancel()
	schema := owner.GetSchemaForNamespace("s58")
	_, err := owner.CreateNode(ctx, &Node{
		ID: "s58:indexed", Labels: []string{"Item"},
		Properties: map[string]any{"k": int64(2)},
	})
	require.NoError(t, err)
	tx, err := schema.BeginSchemaTransaction(ctx, owner.BeginTransaction)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("s58"))
	view, err := tx.Schema(OrdinarySchemaChanges)
	require.NoError(t, err)
	require.NoError(t, view.AddCompositeIndex("online_item", "Item", []string{"k"}))
	online, err := tx.BuildOnlineNodeIndex(ctx, "online_item")
	require.NoError(t, err)
	require.True(t, online)
	require.NoError(t, tx.StageSchemaChanges())
	require.NoError(t, tx.PrepareOnlineSchemaCommit(ctx))

	before := owner.wal.sequence.Load()
	require.True(t, owner.mutationMu.TryLock(), "the build must release journal admission")
	holdingWAL := true
	defer func() {
		if holdingWAL {
			owner.mutationMu.Unlock()
		}
	}()
	done, blocked := startJournalAdmissionProbe(t, owner, engine, func() error { return tx.CommitContext(ctx) })
	require.Equal(t, any(&owner.mutationMu), awaitSnapshotAdmission(t, done, blocked))
	require.True(t, engine.writeBarrier.TryLock(), "online publication must not hold the storage gate while waiting for WAL")
	engine.writeBarrier.Unlock()
	owner.mutationMu.Unlock()
	holdingWAL = false
	awaitSnapshotCompletion(t, done)

	require.Greater(t, owner.wal.sequence.Load(), before, "the direct commit must journal the definition")
	ids, err := schema.PropertyIndexLookup(ctx, "Item", "k", int64(2))
	require.NoError(t, err)
	require.Equal(t, []NodeID{"s58:indexed"}, ids)
}
