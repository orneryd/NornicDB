package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"
)

// A recovery snapshot is a copy of the whole store, so the amount that has
// changed decides when the next one is written, not the clock.
const (
	// snapshotByteShare is the part of the newest snapshot's size that the
	// journal since then reaches before the next one: what is written for
	// snapshots stays in proportion to the changes. One COMMIT for each stored
	// entity is enough as well, however small they are, because a start checks
	// each. A COMMIT is one change of the journal, however many entities it has.
	snapshotByteShare = 0.5
	// snapshotMinBytes and snapshotMinChanges are the least journal that is
	// worth a snapshot of a small store.
	snapshotMinBytes   = 8 << 20
	snapshotMinChanges = 10_000
	// snapshotMaxChanges bounds what the number of COMMITs adds to the next
	// start of a store with many millions of entities.
	snapshotMaxChanges = 1_000_000
	// snapshotMaxAge gives a store with few changes a fresh snapshot as well.
	snapshotMaxAge = 24 * time.Hour
)

// snapshotDue is the one decision whether automatic compaction writes a new
// snapshot. It compares the journal behind the store's recovery point with the
// size of that snapshot and its age. All of it comes from the files when the
// store is opened, so a restart neither leads to a snapshot nor puts one off. A
// store that cannot be recovered completely gets one at once: a new one with its
// first record, one that a native restore has replaced, and one whose journal is
// damaged behind the snapshot, which retiring it has found out. A dying disk can
// damage it again and again, so that is a reason only twice within an hour. After
// a crash the store can be ahead of its journal; one snapshot closes that gap.
func (w *WALEngine) snapshotDue(ctx context.Context, point RecoveryPoint, retirement error) (bool, error) {
	w.wal.mu.Lock()
	written, restored := w.wal.sequence.Load() > 0, w.wal.nativeRestore != nil
	changes, bytes := w.wal.sinceLocked(point.Sequence)
	w.wal.mu.Unlock()
	if point.Path == "" {
		return written || restored, nil
	}
	if errors.Is(retirement, ErrWALCorrupted) && time.Since(w.damageSnapshots[0]) >= time.Hour {
		w.damageSnapshots = [2]time.Time{w.damageSnapshots[1], time.Now()}
		return true, nil
	}
	if w.stoppedUncleanly.Load() {
		return true, nil
	}
	if changes == 0 {
		return false, nil
	}
	nodes, nodeErr := w.engine.NodeCount(ctx)
	edges, edgeErr := w.engine.EdgeCount(ctx)
	if err := errors.Join(nodeErr, edgeErr); err != nil {
		return false, err
	}
	return bytes >= max(snapshotMinBytes, int64(snapshotByteShare*float64(point.Size))) ||
		changes >= changesWorthASnapshot(nodes+edges) ||
		time.Since(point.ModTime) >= snapshotMaxAge, nil
}

// changesWorthASnapshot is the number of COMMITs since the last snapshot that
// makes the next one due, however small they are.
func changesWorthASnapshot(entities int64) int64 {
	return min(max(snapshotMinChanges, entities), snapshotMaxChanges)
}

// recoveryPoint is the snapshot in dir from which the store can be recovered.
// The caller owns compactionMu.
func (w *WALEngine) recoveryPoint(ctx context.Context, dir string) (RecoveryPoint, error) {
	w.wal.mu.Lock()
	restore := w.wal.nativeRestore
	w.wal.mu.Unlock()
	if w.recovery.SnapshotDir != dir {
		w.recovery = RecoverySource{SnapshotDir: dir, JournalDir: w.wal.config.Dir, Key: w.wal.snapshotKey}
	}
	w.recovery.Restore = restore
	return w.recovery.RecoveryPoint(ctx)
}

// retireBehind retires the journal that a confirmed snapshot covers. A failure
// leaves the snapshot valid and the journal longer than necessary: the next
// check repeats this step and needs no new snapshot for it.
func (w *WALEngine) retireBehind(ctx context.Context, snapshot confirmedSnapshot) error {
	if err := w.wal.retireFor(ctx, snapshot, WALSnapshotTruncate); err != nil {
		return fmt.Errorf("failed to truncate WAL (snapshot saved): %w", err)
	}
	if err := w.wal.recordManagedVectorSnapshot(ctx, snapshot.Path, snapshot.Sequence); err != nil {
		return fmt.Errorf("failed to record managed vector snapshot proof: %w", err)
	}
	return nil
}

// checkedPoint returns the store's recovery point for one check. A snapshot from
// an earlier process is read to its end once, so that a damaged one is found while
// the store is healthy: then the one before it counts, or the next one is due. A
// retirement that failed after an earlier snapshot, that a crash has cut off, or
// that has left files behind is repeated here. For that the snapshot is always
// confirmed; if it is damaged, the journal stays and completes the one before it.
func (w *WALEngine) checkedPoint(ctx context.Context, dir string) (point RecoveryPoint, retirement, err error) {
	left, retirement := w.wal.retiredFilesLeft()
	if point, err = w.recoveryPoint(ctx, dir); err != nil || point.Path == "" {
		return point, retirement, err
	}
	unfinished := left || !w.retiredThrough(point)
	if !unfinished && (w.recovery.readable(point) || w.stoppedUncleanly.Load()) { // after a crash this check writes a new one
		return point, retirement, nil
	}
	newest := point.Path
	confirmed, err := w.recovery.confirmedPoint(ctx)
	if err != nil {
		return point, retirement, err
	}
	if point.RecoverySnapshotFile = confirmed.RecoverySnapshotFile; point.Path != newest {
		w.logger().Error("recovery snapshot is damaged and does not count any more", "subsystem", "wal_compaction", "instead", point.Path, slog.Any("error", w.recovery.read[newest].damaged))
	}
	if unfinished && point.Path != "" {
		retirement = errors.Join(retirement, w.retireBehind(ctx, confirmed))
	}
	return point, retirement, nil
}

func (w *WALEngine) retiredThrough(point RecoveryPoint) bool {
	w.wal.mu.Lock()
	defer w.wal.mu.Unlock()
	return point.Sequence <= w.wal.snapshotCut
}

// compactionSnapshot is the population fixed while entity mutations are held.
// Custom stored-reader overrides retain the existing exclusive acquisition.
// encryptionKey is the owner-supplied snapshot-at-rest key: nil keeps the
// unchanged plaintext snapshot, a 32-byte key encrypts the file as it is
// written.
type compactionSnapshot struct {
	engine          Engine
	source          *storedSnapshotSource
	sequence        uint64
	encryptionKey   []byte
	encryptionSuite string
}
type compactionSnapshotWriter func(context.Context, compactionSnapshot, string) error

func saveCompactionSnapshot(ctx context.Context, snapshot compactionSnapshot, path string) error {
	options := SnapshotOptions{Sequence: snapshot.sequence, EncryptionKey: snapshot.encryptionKey, EncryptionSuite: snapshot.encryptionSuite}
	if snapshot.source == nil {
		return SaveStreamingSnapshot(ctx, snapshot.engine, path, options)
	}
	return saveSnapshotFile(path, func(writer io.Writer) error {
		return writeSnapshotPopulation(ctx, writer, options, snapshot.source.StreamNodes, snapshot.source.StreamEdges, snapshot.source.StreamSchemas)
	})
}
