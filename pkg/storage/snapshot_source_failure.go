package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// IsStoredBodyDecodeError reports a structural error in a persisted entity.
// Callers may inspect recovery sources, but must never skip that record.
func IsStoredBodyDecodeError(err error) bool {
	var decode *storedBodyDecodeError
	return errors.As(err, &decode)
}

const failedSnapshotInput = ".snapshot-input-unreadable"

// Publish a hint only. A failed scan is never authority to replace the store.
func recordSnapshotSourceFailure(dir string, cause error) error {
	if !IsStoredBodyDecodeError(cause) {
		return cause
	}
	f, err := os.OpenFile(filepath.Join(dir, failedSnapshotInput), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		err = errors.Join(f.Sync(), f.Close(), SyncDir(dir))
	} else if errors.Is(err, os.ErrExist) {
		err = nil
	}
	return fmt.Errorf("snapshot input unreadable, journal retained and may grow. Preserve the store and restart with a verified recovery snapshot and its journal: %w", errors.Join(cause, err))
}

// RecheckSnapshotSource checks a previous failed compaction against the
// current native store before serving it. Healthy stores pay only a stat.
// Never trust a stale side file as proof of corruption.
func RecheckSnapshotSource(ctx context.Context, engine Engine, dir string) error {
	path := filepath.Join(dir, failedSnapshotInput)
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return ErrInvalidData
	}
	if err := WriteSnapshot(ctx, engine, io.Discard, SnapshotOptions{}); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return SyncDir(dir)
}
