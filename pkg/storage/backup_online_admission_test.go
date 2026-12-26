package storage

import (
	"bytes"
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type pausedBackupOutput struct {
	buffer  bytes.Buffer
	entered chan struct{}
	release chan struct{}
	first   sync.Once
}

func (w *pausedBackupOutput) Write(p []byte) (int, error) {
	w.first.Do(func() {
		close(w.entered)
		<-w.release
	})
	return w.buffer.Write(p)
}

func TestOnlineBackupAllowsAcceptedWriteAndLaterRead(t *testing.T) {
	replacement, err := os.ReadFile(restoreFixture(t, 1))
	require.NoError(t, err)
	source := newTestEngine(t)
	const original NodeID = "backup:original"
	const added NodeID = "backup:added"
	// Pass the framing buffer's threshold while Badger is still streaming, so
	// the pause is inside the actual snapshot rather than the footer flush.
	payload := strings.Repeat("original snapshot body ", 6400)
	_, err = source.CreateNode(t.Context(), &Node{
		ID: original, Properties: map[string]any{"text": payload},
	})
	require.NoError(t, err)

	wal, err := NewWAL(t.TempDir(), nil)
	require.NoError(t, err)
	owner := NewWALEngine(source, wal)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	tx, err := BeginEntityTransaction(t.Context(), owner, CommitModeDirect)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("backup"))
	_, err = tx.CreateNode(t.Context(), &Node{ID: added})
	require.NoError(t, err)
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: tx.ID})
	require.NoError(t, err)
	t.Cleanup(prepared.Abort)

	output := &pausedBackupOutput{entered: make(chan struct{}), release: make(chan struct{})}
	var released sync.Once
	finish := func() { released.Do(func() { close(output.release) }) }
	var workers sync.WaitGroup
	t.Cleanup(func() {
		finish()
		workers.Wait()
	})
	backupDone := make(chan error, 1)
	workers.Go(func() { backupDone <- owner.BackupTo(t.Context(), output) })
	deadline, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-output.entered:
	case err := <-backupDone:
		t.Fatalf("backup returned before pausing output: %v", err)
	case <-deadline.Done():
		t.Fatal("backup did not start streaming")
	}

	writeDone := make(chan struct{})
	var writeErr error
	workers.Go(func() {
		defer close(writeDone)
		receipt, err := owner.SubmitEntityCommit(t.Context(), prepared, nil)
		if err == nil {
			err = receipt.Wait(t.Context())
		}
		writeErr = err
	})
	// Wait for the actual write to finish or for its exclusive admission to
	// block later shared acquisitions. In the latter case the subsequent
	// read is exercising the same admission queue as an online query.
	require.Eventually(t, func() bool {
		select {
		case <-writeDone:
			return true
		default:
		}
		if source.mu.TryRLock() {
			source.mu.RUnlock()
			return false
		}
		return true
	}, 5*time.Second, time.Millisecond, "write neither completed nor reached the engine admission lock")

	readDone := make(chan error, 1)
	workers.Go(func() {
		err := source.CheckQueryAdmission()
		if err == nil {
			_, err = source.GetNode(t.Context(), original)
		}
		readDone <- err
	})
	completion, cancelCompletion := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelCompletion()
	select {
	case err := <-readDone:
		require.NoError(t, err)
	case <-completion.Done():
		t.Fatal("a read arriving after the writer waited for backup output")
	}
	select {
	case <-writeDone:
		require.NoError(t, writeErr)
	case <-completion.Done():
		t.Fatal("the accepted write waited for backup output")
	}
	_, err = source.GetNode(t.Context(), added)
	require.NoError(t, err, "the concurrent commit is visible before the backup resumes")

	// With the stream still paused, the physical read lease prevents Restore
	// from replacing the store. Use the native route to exercise that lease
	// independently of the WAL wrapper's shared backup gate.
	previousTimeout := restoreReadDrainTimeout
	restoreReadDrainTimeout = 50 * time.Millisecond
	t.Cleanup(func() { restoreReadDrainTimeout = previousTimeout })
	err = source.RestoreFrom(completion, bytes.NewReader(replacement))
	require.ErrorContains(t, err, "restore not started: reads or transactions were still open")
	_, err = source.GetNode(t.Context(), added)
	require.NoError(t, err, "a refused restore must leave the live store intact")

	closed := make(chan error, 1)
	workers.Go(func() { closed <- owner.Close() })
	require.Eventually(t, source.work.Closing, 5*time.Second, time.Millisecond, "Close should seal admission while the admitted backup still owns the handle")
	select {
	case err := <-closed:
		t.Fatalf("engine retired before the backup finished: %v", err)
	default:
	}

	finish()
	select {
	case err := <-backupDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("backup did not finish after output resumed")
	}

	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the backup finished")
	}

	target := newTestEngine(t)
	require.NoError(t, target.RestoreFrom(t.Context(), bytes.NewReader(output.buffer.Bytes())))
	node, err := target.GetNode(t.Context(), original)
	require.NoError(t, err)
	require.Equal(t, payload, node.Properties["text"])
	_, err = target.GetNode(t.Context(), added)
	require.ErrorIs(t, err, ErrNotFound, "the archive contains the earlier committed cut")
}
