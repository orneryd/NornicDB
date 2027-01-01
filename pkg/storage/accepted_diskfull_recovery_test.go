// Author: N152-894 lane. A WAL accepted entity command whose journal
// acknowledgement failed with ENOSPC keeps a pending receipt until recovery
// settles it, and a pending receipt refuses every snapshot cut. The journal is
// the acceptance oracle, exactly as at an engine restart: a record the journal
// holds is applied through the existing accepted owner, and a command the
// journal does not hold was never accepted and is discarded. Both resolutions
// must happen in the running engine, without a restart.
package storage

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// acceptedDiskFullTarget is the WAL writer's actual bufio destination. While
// full it produces real sticky bufio.ENOSPC behavior; once space is restored
// it delegates writes again without any test-side bufio.Reset. In recorded
// mode the bytes reach the file and only the post-write acknowledgement fails.
type acceptedDiskFullTarget struct {
	file                *os.File
	full                atomic.Bool
	recordBeforeFailure bool
}

func (t *acceptedDiskFullTarget) Write(p []byte) (int, error) {
	if !t.full.Load() {
		return t.file.Write(p)
	}
	if t.recordBeforeFailure {
		n, err := t.file.Write(p)
		if err != nil {
			return n, err
		}
		return n, fmt.Errorf("write journal record: %w", syscall.ENOSPC)
	}
	return 0, syscall.ENOSPC
}

func TestAcceptedEntityCommitDiskFullRecoveryWithoutRestart(t *testing.T) {
	for _, scenario := range []string{"journaled-record", "unwritten-record"} {
		t.Run(scenario, func(t *testing.T) {
			t.Cleanup(config.WithWALEnabled())
			base, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
			require.NoError(t, err)
			walDir := t.TempDir()
			wal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate", SnapshotInterval: 5 * time.Millisecond})
			require.NoError(t, err)
			owner := NewWALEngine(base, wal)
			t.Cleanup(func() { _ = owner.Close() })
			var publications, settlements atomic.Int32
			base.OnNodeCreated(func(*Node) { publications.Add(1) })
			// Deterministic write failure through the real bufio writer: the disk is
			// full when the journal acknowledgement of the accepted command is written.
			target := &acceptedDiskFullTarget{file: wal.physical.Handle(), recordBeforeFailure: scenario == "journaled-record"}
			target.full.Store(true)
			wal.mu.Lock()
			wal.setWriterLocked(target)
			wal.mu.Unlock()
			tx, err := base.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			_, err = tx.CreateNode(t.Context(), &Node{ID: "test:accepted", Properties: map[string]any{"v": "accepted"}})
			require.NoError(t, err)
			prepared, err := tx.PrepareEntityCommit(context.Background(), EntityCommitRequest{LogicalID: "disk-full-recovery"})
			require.NoError(t, err)
			t.Cleanup(prepared.Abort)
			payload, err := EncodeEntityTransaction(EntityTransactionRequest{Namespace: "test", LogicalID: prepared.LogicalID(), Operations: prepared.Operations()})
			require.NoError(t, err)
			receipt, err := owner.SubmitEntityCommit(context.Background(), prepared, func(CommitOutcome) { settlements.Add(1) })
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			outcome := receipt.WaitOutcome(ctx)
			require.Equal(t, CommitRecoveryPending, outcome.State)
			var accepted *AcceptedCommitError
			require.ErrorAs(t, outcome.Err, &accepted)
			require.ErrorIs(t, accepted.Err, syscall.ENOSPC)
			require.Contains(t, outcome.Err.Error(), "committed-pending or unknown")
			require.Zero(t, publications.Load())
			require.Zero(t, settlements.Load())
			_, err = base.GetStoredNode(t.Context(), "test:accepted")
			require.ErrorIs(t, err, ErrNotFound, "the accepted command applies nothing before recovery")
			require.Equal(t, map[string]int{"test/disk-full-recovery": 1}, pendingEntityCommitIdentities(owner))
			require.EqualValues(t, 1, wal.Stats().TotalWrites, "only the accepted command is journaled")

			// The automatic snapshot owner must not cut the journal while the
			// pending command's record may live only there, and it must not
			// discard a command whose journal it cannot read yet.
			require.NoError(t, owner.EnableAutoCompaction(t.TempDir()))
			time.Sleep(100 * time.Millisecond)
			total, _ := owner.GetSnapshotStats()
			require.Zero(t, total, "the pending accepted command refuses the snapshot cut")
			require.Equal(t, map[string]int{"test/disk-full-recovery": 1}, pendingEntityCommitIdentities(owner),
				"a journal that cannot be flushed decides nothing")
			require.Zero(t, settlements.Load())

			// Space is restored: the journal accepts writes again. The test never
			// resets the bufio writer; production recovery must repair its sticky
			// ENOSPC state through the same target.
			target.full.Store(false)
			require.Eventually(t, func() bool {
				total, _ := owner.GetSnapshotStats()
				return total > 0
			}, 20*time.Second, 5*time.Millisecond,
				"the next automatic snapshot recovers the accepted command and cuts the journal")
			require.EqualValues(t, 1, settlements.Load())
			require.Empty(t, pendingEntityCommitIdentities(owner), "recovery settles the pending receipt")
			require.EqualValues(t, 2, wal.Stats().TotalWrites,
				"recovery applies the journaled command and the snapshot checkpoints it, without journaling the command again")

			switch scenario {
			case "journaled-record":
				require.NoError(t, receipt.Wait(ctx))
				node, err := base.GetStoredNode(t.Context(), "test:accepted")
				require.NoError(t, err)
				require.Equal(t, "accepted", node.Properties["v"])
				require.EqualValues(t, 1, publications.Load())
				require.NoError(t, ApplyAcceptedEntityTransaction(owner, payload))
				require.EqualValues(t, 1, publications.Load(), "an already applied accepted command is never applied again")
				require.NoError(t, base.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:accepted", Properties: map[string]any{"v": "writable"}}}),
					"settlement releases accepted authority")
				count, err := base.NodeCount(t.Context())
				require.NoError(t, err)
				require.EqualValues(t, 1, count)
			case "unwritten-record":
				require.ErrorIs(t, receipt.Wait(ctx), syscall.ENOSPC, "the discarded command reports the failed acknowledgement")
				_, err := base.GetStoredNode(t.Context(), "test:accepted")
				require.ErrorIs(t, err, ErrNotFound, "a command the journal does not hold is never applied")
				require.Zero(t, publications.Load())
				_, err = base.CreateNode(t.Context(), &Node{ID: "test:accepted", Properties: map[string]any{"v": "writable"}})
				require.NoError(t, err, "the discard releases accepted authority")
			}
		})
	}
}
