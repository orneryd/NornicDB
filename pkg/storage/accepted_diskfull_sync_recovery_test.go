package storage

import (
	"context"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestAcceptedDiskFullRecoveryKeepsReceiptPendingUntilSyncWorks(t *testing.T) {
	for _, recorded := range []bool{false, true} {
		name := "unwritten"
		if recorded {
			name = "journaled"
		}
		t.Run(name, func(t *testing.T) {
			t.Cleanup(config.WithWALEnabled())
			base, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
			require.NoError(t, err)
			dir := t.TempDir()
			wal, err := NewWAL(dir, &WALConfig{Dir: dir, SyncMode: "immediate"})
			require.NoError(t, err)
			owner := NewWALEngine(base, wal)
			t.Cleanup(func() { _ = owner.Close() })
			var publications, settlements atomic.Int32
			base.OnNodeCreated(func(*Node) { publications.Add(1) })
			target := &acceptedDiskFullTarget{file: wal.physical.Handle(), recordBeforeFailure: recorded}
			target.full.Store(true)
			wal.mu.Lock()
			wal.setWriterLocked(target)
			wal.mu.Unlock()
			prepared := prepareAcceptedDiskFullNode(t, base, "test:sync-recovery", "kept", "sync-recovery")
			receipt, err := owner.SubmitEntityCommit(context.Background(), prepared, func(CommitOutcome) { settlements.Add(1) })
			require.NoError(t, err)
			require.Equal(t, CommitRecoveryPending, receipt.WaitOutcome(t.Context()).State)
			target.full.Store(false)

			// Writes to the same owned target now work, but the actual WAL sync
			// handle fails deterministically. No global hook or buffer Reset is
			// needed to distinguish write recovery from durability recovery.
			failedSync, err := os.Open(walActivePath(dir))
			require.NoError(t, err)
			require.NoError(t, failedSync.Close())
			original := wal.physical.Handle()
			wal.mu.Lock()
			wal.installFileLocked(failedSync)
			wal.setWriterLocked(target)
			wal.physical.MarkPoisoned()
			wal.mu.Unlock()
			t.Cleanup(func() { wal.mu.Lock(); wal.installFileLocked(original); wal.setWriterLocked(target); wal.mu.Unlock() })
			settled, err := owner.recoverPendingEntityCommits(t.Context())
			require.ErrorIs(t, err, os.ErrClosed)
			require.Zero(t, settled)
			require.Equal(t, CommitRecoveryPending, receipt.Outcome().State)
			require.Zero(t, publications.Load())
			require.Zero(t, settlements.Load())
			require.Equal(t, map[string]int{"test/sync-recovery": 1}, pendingEntityCommitIdentities(owner))

			wal.mu.Lock()
			wal.installFileLocked(original)
			wal.setWriterLocked(target)
			wal.physical.MarkPoisoned()
			wal.mu.Unlock()
			settled, err = owner.recoverPendingEntityCommits(t.Context())
			require.NoError(t, err)
			require.Equal(t, 1, settled)
			require.EqualValues(t, 1, settlements.Load())
			require.Empty(t, pendingEntityCommitIdentities(owner))
			if recorded {
				require.NoError(t, receipt.Wait(t.Context()))
				require.EqualValues(t, 1, publications.Load())
			} else {
				require.ErrorIs(t, receipt.Wait(t.Context()), syscall.ENOSPC)
				require.Zero(t, publications.Load())
			}
			settled, err = owner.recoverPendingEntityCommits(t.Context())
			require.NoError(t, err)
			require.Zero(t, settled, "a settled receipt is never applied twice")
		})
	}
}
