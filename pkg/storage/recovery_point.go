package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

// NativeRestore says that a native restore has replaced the store. Everything
// the journal holds through Through belongs to the store that is gone, and so
// does every snapshot of it.
type NativeRestore struct {
	Through uint64
	// At is set for the marker of an older version, which did not record the
	// sequence: a snapshot of the restored store is then newer than the marker.
	At time.Time
}

func (r *NativeRestore) replaced(snapshot RecoverySnapshotFile) bool {
	if r == nil {
		return false
	}
	if !r.At.IsZero() {
		return !snapshot.ModTime.After(r.At)
	}
	return snapshot.Sequence < r.Through
}

// RecoverySource names the files a store can be recovered from.
type RecoverySource struct {
	SnapshotDir, JournalDir string
	Restore                 *NativeRestore // nil: never restored
	Key                     []byte
	read                    map[string]readRecoverySnapshot
	syncDir                 func(string) error // replaced in tests
}

// readRecoverySnapshot is what is known of one snapshot file, as long as its
// size and time stay the same.
type readRecoverySnapshot struct {
	RecoverySnapshotFile
	confirmed os.FileInfo // the file that was read to its end and synced
	damaged   error       // found while reading it
}

// RecoveryPoint is the snapshot that a recovery of the present store starts
// from. The journal behind its Sequence completes it. Without a valid snapshot
// Path is empty and Refused says why the existing files are none.
type RecoveryPoint struct {
	RecoverySnapshotFile
	Refused error
}

// RecoveryPoint answers from what the present store can be recovered. A snapshot
// is valid if it can be read, if no journal record behind its sequence has been
// retired, and if it was not taken of a store that a native restore has replaced.
// Of the valid ones the highest sequence counts: file times can change when a
// data directory is copied or a clock moves.
//
// It is the one answer to that question. The rebuild of a damaged store starts
// from this snapshot, its size and age decide when the next one is due, the
// journal is retired up to its sequence, and pruning never deletes it.
func (s *RecoverySource) RecoveryPoint(ctx context.Context) (RecoveryPoint, error) {
	var point RecoveryPoint
	files, err := RecoverySnapshotFiles(s.SnapshotDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return point, err
	}
	manifest, err := accessWALManifest(s.JournalDir, walReadManifest, nil)
	if err != nil {
		return point, fmt.Errorf("wal: failed to inspect recovery boundary: %w", err)
	}
	read := make(map[string]readRecoverySnapshot, len(files))
	for _, file := range files {
		known, same := s.read[file.Path]
		if same = same && known.Size == file.Size && known.ModTime.Equal(file.ModTime); same {
			file.Sequence = known.Sequence
		} else if file.Sequence, err = ReadSnapshotSequenceWithKey(ctx, file.Path, s.Key); err != nil {
			if ctx.Err() != nil {
				return point, ctx.Err()
			}
			point.Refused = errors.Join(point.Refused, fmt.Errorf("inspect recovery snapshot %s: %w", file.Path, err))
			continue
		}
		if !same {
			known = readRecoverySnapshot{RecoverySnapshotFile: file}
		}
		read[file.Path] = known
		switch {
		case known.damaged != nil:
			point.Refused = errors.Join(point.Refused, known.damaged)
		case s.Restore.replaced(file):
			point.Refused = errors.Join(point.Refused, fmt.Errorf("recovery snapshot %s belongs to the store that a native restore has replaced", file.Path))
		case file.Sequence < manifest.RetiredThrough:
			point.Refused = errors.Join(point.Refused, retiredBeyond(file.Sequence, manifest.RetiredThrough))
		case point.Path == "" || file.Sequence > point.Sequence || file.Sequence == point.Sequence && file.Path > point.Path:
			point.RecoverySnapshotFile = file
		}
	}
	s.read = read
	if point.Path != "" {
		point.Refused = nil
	}
	return point, nil
}

// confirmedSnapshot is a recovery point that files may be deleted for: the
// journal before it and older snapshots. This process has just published it
// without an error, or confirmedPoint has looked at it.
type confirmedSnapshot struct{ RecoverySnapshotFile }

// confirmedPoint is the recovery point after everything has been checked that a
// deletion relies on. RecoveryPoint reads the beginning of a file, which is
// enough to say when the next snapshot is due. A file from an earlier check or
// an earlier process may have been damaged since, or its name may not have
// reached the disk. So it is read from its first record to its last, and then the
// file and its directory are synced. A damaged one is no recovery point: the
// answer is the next valid one, or none.
//
// It is read once as long as it is the same file with the same size and time. A
// disk that changes a byte of it after that, without a write, goes unnoticed
// until the next process asks.
func (s *RecoverySource) confirmedPoint(ctx context.Context) (confirmedSnapshot, error) {
	for {
		point, err := s.RecoveryPoint(ctx)
		if err != nil || point.Path == "" {
			return confirmedSnapshot{}, err
		}
		known := s.read[point.Path]
		info, err := os.Stat(point.Path)
		if err != nil {
			return confirmedSnapshot{}, fmt.Errorf("confirm recovery snapshot: %w", err)
		}
		if known.confirmed == nil || !os.SameFile(known.confirmed, info) {
			if known.damaged = readSnapshotToEnd(ctx, point.Path, s.Key); known.damaged != nil {
				if ctx.Err() != nil {
					return confirmedSnapshot{}, ctx.Err()
				}
				known.damaged = fmt.Errorf("recovery snapshot %s is damaged: %w", point.Path, known.damaged)
				s.read[point.Path] = known
				continue
			}
		}
		if err := s.syncSnapshot(point.Path); err != nil {
			return confirmedSnapshot{}, fmt.Errorf("sync recovery snapshot %s: %w", point.Path, err)
		}
		known.confirmed = info
		s.read[point.Path] = known
		return confirmedSnapshot{point.RecoverySnapshotFile}, nil
	}
}

func (s *RecoverySource) syncSnapshot(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	sync := s.syncDir
	if sync == nil {
		sync = syncDir
	}
	return errors.Join(file.Sync(), file.Close(), sync(s.SnapshotDir))
}

// readSnapshotToEnd reads a snapshot the way a rebuild does: the framed formats
// with their checksums and their count at the end, the older JSON format whole.
func readSnapshotToEnd(ctx context.Context, path string, key []byte) error {
	streaming, err := IsStreamingSnapshot(path)
	if err != nil {
		return err
	}
	if !streaming && len(key) == 0 {
		if streaming, err = IsEncryptedSnapshot(path); err != nil {
			return err
		}
		if !streaming {
			_, err := LoadSnapshot(ctx, path)
			return err
		}
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = ReadSnapshotWithKey(ctx, file, snapshotEndVisitor{}, key)
	return err
}

// snapshotEndVisitor reads a snapshot only to see that it is complete.
type snapshotEndVisitor struct{}

func (snapshotEndVisitor) VisitNode(ctx context.Context, _ *Node) error { return ctx.Err() }
func (snapshotEndVisitor) VisitEdge(ctx context.Context, _ *Edge) error { return ctx.Err() }

func retiredBeyond(snapshot, retired uint64) error {
	return fmt.Errorf("wal: snapshot sequence %d is older than retired journal sequence %d; refusing incomplete recovery", snapshot, retired)
}
