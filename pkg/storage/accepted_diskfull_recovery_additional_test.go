package storage

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// acceptedPartialDiskTarget writes a torn prefix of the next flush to the
// journal and then raises ENOSPC through the real bufio writer.
type acceptedPartialDiskTarget struct {
	file      *os.File
	full      atomic.Bool
	remaining atomic.Int64
}

func (t *acceptedPartialDiskTarget) Write(p []byte) (int, error) {
	if !t.full.Load() {
		return t.file.Write(p)
	}
	limit := int(t.remaining.Load())
	if limit <= 0 {
		return 0, syscall.ENOSPC
	}
	if limit > len(p) {
		limit = len(p)
	}
	n, err := t.file.Write(p[:limit])
	t.remaining.Add(-int64(n))
	if err != nil {
		return n, err
	}
	return n, syscall.ENOSPC
}

func prepareAcceptedDiskFullNode(t *testing.T, base *BadgerEngine, id, value, logicalID string) *PreparedEntityCommit {
	t.Helper()
	tx, err := base.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	_, err = tx.CreateNode(t.Context(), &Node{ID: NodeID(id), Properties: map[string]any{"v": value}})
	require.NoError(t, err)
	prepared, err := tx.PrepareEntityCommit(context.Background(), EntityCommitRequest{LogicalID: logicalID})
	require.NoError(t, err)
	t.Cleanup(prepared.Abort)
	return prepared
}

func TestAcceptedEntityCommitDiskFullRecoveryPreservesAcknowledgedRecordAndTruncatesPartialFrame(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	base, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	walDir := t.TempDir()
	wal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	owner := NewWALEngine(base, wal)
	t.Cleanup(func() { _ = owner.Close() })

	_, err = owner.CreateNode(t.Context(), &Node{ID: "test:acknowledged", Properties: map[string]any{"v": "kept"}})
	require.NoError(t, err)
	require.NoError(t, wal.Sync())
	info, err := os.Stat(walActivePath(walDir))
	require.NoError(t, err)
	acknowledgedSize := info.Size()
	require.Positive(t, acknowledgedSize)
	beforeEntries, err := ReadWALEntriesFromDir(t.Context(), walDir)
	require.NoError(t, err)
	require.NotEmpty(t, beforeEntries)

	target := &acceptedPartialDiskTarget{file: wal.physical.Handle()}
	target.remaining.Store(64)
	target.full.Store(true)
	wal.mu.Lock()
	wal.setWriterLocked(target)
	wal.mu.Unlock()

	prepared := prepareAcceptedDiskFullNode(t, base, "test:torn", "torn", "torn-frame")
	receipt, err := owner.SubmitEntityCommit(context.Background(), prepared, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	outcome := receipt.WaitOutcome(ctx)
	require.Equal(t, CommitRecoveryPending, outcome.State)
	require.ErrorIs(t, acceptedCause(outcome.Err), syscall.ENOSPC)
	require.Equal(t, map[string]int{"test/torn-frame": 1}, pendingEntityCommitIdentities(owner))
	tornInfo, err := os.Stat(walActivePath(walDir))
	require.NoError(t, err)
	require.Greater(t, tornInfo.Size(), acknowledgedSize, "the failed flush left a partial frame after the owned boundary")

	// Restore space through the same target. Recovery must verify and
	// truncate the torn tail at the last complete record boundary, preserving
	// the acknowledged record and discarding the never-complete one.
	target.full.Store(false)
	settled, err := owner.recoverPendingEntityCommits(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, settled)
	require.ErrorIs(t, receipt.Wait(ctx), syscall.ENOSPC)
	require.Empty(t, pendingEntityCommitIdentities(owner))
	afterInfo, err := os.Stat(walActivePath(walDir))
	require.NoError(t, err)
	require.Equal(t, acknowledgedSize, afterInfo.Size(), "torn bytes are truncated at the verified owned record boundary")
	afterEntries, err := ReadWALEntriesFromDir(t.Context(), walDir)
	require.NoError(t, err)
	require.Equal(t, len(beforeEntries), len(afterEntries), "no acknowledged journal record is lost")
	kept, err := base.GetStoredNode(t.Context(), "test:acknowledged")
	require.NoError(t, err)
	require.Equal(t, "kept", kept.Properties["v"])
	_, err = base.GetStoredNode(t.Context(), "test:torn")
	require.ErrorIs(t, err, ErrNotFound)

	// The public snapshot admission path still cuts and publishes after the
	// journal writer has been recovered in place.
	require.NoError(t, owner.CreateRecoveryBaseline(t.Context(), t.TempDir()))
	require.Empty(t, pendingEntityCommitIdentities(owner))
}

func TestAcceptedEntityCommitRecoverySkipsFreshlyRegisteredAppend(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	base, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	walDir := t.TempDir()
	wal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	owner := NewWALEngine(base, wal)
	t.Cleanup(func() { _ = owner.Close() })
	var publications, settlements atomic.Int32
	base.OnNodeCreated(func(*Node) { publications.Add(1) })
	prepared := prepareAcceptedDiskFullNode(t, base, "test:fresh-race", "fresh", "fresh-race")

	registered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	ctx := WithPublicationDecision(t.Context(), func(_ context.Context, _ PublicationIdentity, action func() error) error {
		close(registered)
		<-release
		return action()
	})

	type submission struct {
		receipt *CommitReceipt
		err     error
	}
	submitted := make(chan submission, 1)
	go func() {
		receipt, err := owner.SubmitEntityCommit(ctx, prepared, func(CommitOutcome) { settlements.Add(1) })
		submitted <- submission{receipt: receipt, err: err}
	}()
	<-registered

	count := 0
	sawUnparked := false
	owner.pendingEntityCommits.Range(func(_, value any) bool {
		accepted := value.(*walAcceptedEntityCommit)
		count++
		if !accepted.handle.parkedReceipt() {
			sawUnparked = true
		}
		return true
	})
	require.Equal(t, 1, count, "the command is registered in the pending registry")
	require.True(t, sawUnparked, "its append has not parked the receipt yet")
	require.Zero(t, wal.Sequence())

	settled, err := owner.recoverPendingEntityCommits(t.Context())
	require.NoError(t, err, "recovery must not treat a freshly registered command as parked")
	require.Zero(t, settled)
	require.Equal(t, map[string]int{"test/fresh-race": 1}, pendingEntityCommitIdentities(owner))
	require.Zero(t, publications.Load())
	require.Zero(t, settlements.Load())

	unblock()
	result := <-submitted
	require.NoError(t, result.err)
	outcome := result.receipt.WaitOutcome(t.Context())
	require.Equal(t, CommitApplied, outcome.State)
	require.NoError(t, outcome.Err)
	require.EqualValues(t, 1, publications.Load())
	require.EqualValues(t, 1, settlements.Load())
	require.Empty(t, pendingEntityCommitIdentities(owner))
	node, err := base.GetStoredNode(t.Context(), "test:fresh-race")
	require.NoError(t, err)
	require.Equal(t, "fresh", node.Properties["v"])
	require.NoError(t, owner.CreateRecoveryBaseline(t.Context(), t.TempDir()))
}

type restoreReplayProbe struct {
	*BadgerEngine
	restores             atomic.Int32
	applied              atomic.Bool
	restoreBeforeApplied atomic.Bool
	restoreCalled        chan struct{}
	restoreOnce          sync.Once
}

func (p *restoreReplayProbe) GetInnerEngine() Engine { return p.BadgerEngine }

func (p *restoreReplayProbe) Restore(string) error {
	p.restores.Add(1)
	if !p.applied.Load() {
		p.restoreBeforeApplied.Store(true)
	}
	p.restoreOnce.Do(func() { close(p.restoreCalled) })
	return nil
}

func TestAcceptedEntityCommitRecoverySerializesWithRestoreAndSnapshotAdmission(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	base, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	walDir := t.TempDir()
	wal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	probe := &restoreReplayProbe{BadgerEngine: base, restoreCalled: make(chan struct{})}
	owner := NewWALEngine(probe, wal)
	t.Cleanup(func() { _ = owner.Close() })

	applying := make(chan struct{})
	releaseApply := make(chan struct{})
	var appliedOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(releaseApply) }) }
	t.Cleanup(unblock)
	require.NoError(t, base.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) {
		return func(StoredEntityPublication) (func(), error) {
			appliedOnce.Do(func() { close(applying) })
			<-releaseApply
			probe.applied.Store(true)
			return func() {}, nil
		}, nil
	}, nil))

	target := &acceptedDiskFullTarget{file: wal.physical.Handle(), recordBeforeFailure: true}
	target.full.Store(true)
	wal.mu.Lock()
	wal.setWriterLocked(target)
	wal.mu.Unlock()

	prepared := prepareAcceptedDiskFullNode(t, base, "test:serialized", "serialized", "restore-replay")
	receipt, err := owner.SubmitEntityCommit(context.Background(), prepared, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	outcome := receipt.WaitOutcome(ctx)
	require.Equal(t, CommitRecoveryPending, outcome.State)
	require.Equal(t, map[string]int{"test/restore-replay": 1}, pendingEntityCommitIdentities(owner))
	target.full.Store(false)

	snapshotDone := make(chan error, 1)
	go func() {
		snapshotDone <- owner.CreateRecoveryBaseline(ctx, t.TempDir())
	}()
	select {
	case <-applying:
	case <-ctx.Done():
		t.Fatal("snapshot admission did not start accepted command replay")
	}

	restoreDone := make(chan error, 1)
	go func() { restoreDone <- owner.Restore("probe-restore") }()
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-restoreDone:
		t.Fatalf("Restore overlapped recovery replay: %v", err)
	default:
	}
	require.Zero(t, probe.restores.Load(), "Restore must wait for the in-progress replay")

	unblock()
	select {
	case err := <-snapshotDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("snapshot admission did not finish after replay completed")
	}
	select {
	case err := <-restoreDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("Restore did not finish after replay completed")
	}
	select {
	case <-probe.restoreCalled:
	default:
		t.Fatal("Restore did not run")
	}
	require.EqualValues(t, 1, probe.restores.Load())
	require.False(t, probe.restoreBeforeApplied.Load(), "Restore replaced the store only after replay settled")
	require.True(t, probe.applied.Load())
	require.NoError(t, receipt.Wait(ctx))
	require.Empty(t, pendingEntityCommitIdentities(owner))
}
