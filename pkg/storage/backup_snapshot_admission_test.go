package storage

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// pausedBackup starts a backup of lab that stops in the middle of its stream
// until the gate is released, and returns what it has written and its outcome.
func pausedBackup(t *testing.T, lab *snapshotDueLab) (*fixtureowner.PauseGate, *pausedBackupOutput, chan error) {
	t.Helper()
	// More than the framing buffer holds, so the pause lies inside the stream.
	lab.set("before", map[string]any{"text": strings.Repeat("a line of a long text ", 6400), "rev": int64(1)})
	gate := fixtureowner.NewPauseGate()
	gate.Armed.Store(true)
	output, done := &pausedBackupOutput{gate: gate}, make(chan error, 1)
	t.Cleanup(gate.ReleaseWrites)
	go func() { done <- lab.BackupTo(context.Background(), output) }()
	select {
	case <-gate.Entered:
	case err := <-done:
		t.Fatalf("the backup ended before its pause: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the backup did not start")
	}
	return gate, output, done
}

func endsBesideIt(t *testing.T, what string, run func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		require.NoError(t, err, what)
	case <-time.After(10 * time.Second):
		t.Fatalf("%s waits for the other one to end", what)
	}
}

// A snapshot cut waits for every share of the mutation lock, and while it waits
// no new write gets one. A backup runs for minutes, so it must hold none.
func TestSnapshotDueDuringABackupHoldsUpNoWrite(t *testing.T) {
	lab := newSnapshotDueLab(t)
	gate, output, done := pausedBackup(t, lab)
	write := func(id string) {
		endsBesideIt(t, "a write", func() error {
			_, err := lab.CreateNode(t.Context(), &Node{ID: NodeID("test:" + id)})
			return err
		})
	}
	write("beside")
	endsBesideIt(t, "a check that writes a snapshot", func() error { return lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot) })
	files, err := RecoverySnapshotFiles(lab.snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	write("behind the cut")
	endsBesideIt(t, "a check that has nothing to do", func() error { return lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot) })

	gate.ReleaseWrites()
	require.NoError(t, <-done)
	target := newTestEngine(t)
	require.NoError(t, target.RestoreFrom(t.Context(), bytes.NewReader(output.buffer.Bytes())))
	_, err = target.GetNode(t.Context(), "test:before")
	require.NoError(t, err)
	_, err = target.GetNode(t.Context(), "test:beside")
	require.ErrorIs(t, err, ErrNotFound, "the backup is the store at its own beginning")
	for _, id := range []NodeID{"test:before", "test:beside", "test:behind the cut"} {
		_, err := lab.recovered().GetNode(t.Context(), id)
		require.NoError(t, err, "the snapshot and the journal hold everything: %s", id)
	}
}

// The other way round: a backup begins while a snapshot is cut, and while it is
// written.
func TestBackupBeginsWhileASnapshotIsTaken(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("doc", map[string]any{"rev": int64(1)})
	backup := func() error { return lab.BackupTo(t.Context(), io.Discard) }

	require.NoError(t, lab.lockExclusiveMutation(t.Context()))
	endsBesideIt(t, "a backup during the cut", backup)
	lab.mutationMu.Unlock()
	require.NoError(t, lab.createSnapshotAndCompact(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
		endsBesideIt(t, "a backup beside the writing of a snapshot", backup)
		return saveCompactionSnapshot(ctx, snapshot, path)
	}))
	require.NotEmpty(t, lab.point().Path)
}

// A stop waits for the backup, which reads the store, and ends a snapshot that
// is being written. Neither keeps the other one from ending.
func TestStopDuringABackupAndASnapshot(t *testing.T) {
	lab := newSnapshotDueLab(t)
	gate, _, done := pausedBackup(t, lab)
	writing, snapshot := make(chan struct{}), make(chan error, 1)
	require.NotNil(t, startOwnedWorker(&lab.work, lab.work.Context(), func(ctx context.Context) {
		snapshot <- lab.createSnapshotAndCompact(ctx, func(ctx context.Context, _ compactionSnapshot, _ string) error {
			close(writing)
			<-ctx.Done()
			return ctx.Err()
		})
	}))
	<-writing
	closed := make(chan error, 1)
	go func() { closed <- lab.Close() }()
	select {
	case err := <-snapshot:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the stop does not end the snapshot while a backup runs")
	}
	select {
	case err := <-closed:
		t.Fatalf("the store was closed under a running backup: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	gate.ReleaseWrites()
	require.NoError(t, <-done)
	require.NoError(t, <-closed)
}
