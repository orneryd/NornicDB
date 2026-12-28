package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// RecoverySnapshotFile is one published recovery snapshot.
type RecoverySnapshotFile struct {
	Path    string
	Size    int64
	ModTime time.Time
	// Sequence is the last journal record the snapshot covers. Only a
	// RecoveryPoint has read it.
	Sequence uint64
}

// confirmedSnapshot is a snapshot that files may be deleted for: the journal
// before it and older snapshots. This process has just published it without an
// error (published), or it has read it to its end (confirmedPoint). Its Sequence
// is the one of the content, not of a remembered header.
type confirmedSnapshot struct{ RecoverySnapshotFile }

// vouchedSnapshot is for the exported functions only: a program that embeds the
// storage says that its snapshot is complete and on the disk.
func vouchedSnapshot(file RecoverySnapshotFile) confirmedSnapshot { return confirmedSnapshot{file} }

// removeRecoveryFiles is the only function that deletes finished journal files
// and published snapshots, and it wants the snapshot that makes them needless.
// Every other change of such a file writes it anew with the same records
// (replaceRecoveryFile), moves the active journal file, or cuts the unfinished
// end of the active file. TestRecoveryFilesAreChangedInKnownPlacesOnly guards
// against a new direct call.
func removeRecoveryFiles(snapshot confirmedSnapshot, paths []string, before func() error) error {
	if len(paths) == 0 {
		return nil
	}
	if snapshot == (confirmedSnapshot{}) {
		return errors.New("wal: recovery files are deleted for a confirmed snapshot only")
	}
	dirs := map[string]bool{}
	for _, path := range paths {
		if path == snapshot.Path {
			continue
		}
		if before != nil {
			if err := before(); err != nil {
				return err
			}
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove recovery file: %w", err)
		}
		dirs[filepath.Dir(path)] = true
	}
	for dir := range dirs {
		if err := syncDir(dir); err != nil {
			return err
		}
	}
	return nil
}

// replaceRecoveryFile puts a complete and synced copy with the same records in
// the place of a journal file: with its property epochs closed, encrypted, or in
// the current format.
func replaceRecoveryFile(rewritten, path string) error {
	if err := os.Rename(rewritten, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}
