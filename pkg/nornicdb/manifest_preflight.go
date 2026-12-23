package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/orneryd/nornicdb/pkg/storage"
)

var errDamagedManifest = errors.New("damaged MANIFEST")

// Badger creates an absent MANIFEST and removes tables outside its last
// complete record. Reject that destructive open before it can discard the
// only copy of a store. New directories have no native or recovery files.
func checkRecoveryPrimary(ctx context.Context, dir string, key []byte, published bool) error {
	err := storage.VerifyPreparedDatabaseManifest(dir)
	switch {
	case err == nil:
		file, err := os.Open(filepath.Join(dir, "MANIFEST"))
		if err != nil {
			return err
		}
		manifest, end, readErr := badger.ReplayManifestFile(file, 0, badger.DefaultOptions(dir).WithLogger(nil))
		info, statErr := file.Stat()
		if err := errors.Join(statErr, file.Close()); err != nil {
			return err
		}
		// Badger owns validation of malformed headers and unsupported versions.
		// A short final frame, on the other hand, looks like a successful open.
		if readErr == nil {
			if end != info.Size() || len(manifest.Tables) == 0 && hasTableFiles(dir) {
				return damagedManifest(dir, fmt.Errorf("incomplete MANIFEST at byte %d", end))
			}
			// A legacy journal can omit acknowledged entity images. While its
			// post-upgrade recovery baseline is pending, an unnamed SST cannot
			// be distinguished from a lost MANIFEST tail; deleting it would
			// silently lose acknowledged writes.
			pending, pendingErr := historicalRecoveryBaselineIsPending(dir)
			if pendingErr != nil {
				return pendingErr
			}
			if pending && manifestMissesTableFile(dir, manifest.Tables) {
				return damagedManifest(dir, fmt.Errorf("MANIFEST does not name every table file at byte %d", end))
			}
		}
	case errors.Is(err, os.ErrNotExist):
		entries, listErr := os.ReadDir(dir)
		if listErr != nil && !errors.Is(listErr, os.ErrNotExist) {
			return listErr
		}
		if published || !hasPostRestoreSnapshot(dir) {
			return damagedManifest(dir, err)
		}
		for _, entry := range entries {
			if entry.Name() == "snapshots" {
				files, listErr := os.ReadDir(filepath.Join(dir, "snapshots"))
				if listErr != nil {
					return listErr
				}
				if len(files) > 0 {
					return damagedManifest(dir, err)
				}
			}
			switch filepath.Ext(entry.Name()) {
			case ".sst", ".vlog", ".mem":
				return damagedManifest(dir, err)
			}
		}
		if hasRecoverableArtifacts(dir) {
			if failure := checkInitialJournal(ctx, filepath.Join(dir, "wal"), key); failure != nil {
				return damagedManifest(dir, failure)
			}
		}
	default:
		return err
	}
	return nil
}

func manifestMissesTableFile(dir string, tables map[uint64]badger.TableManifest) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		id, ok := table.ParseFileID(entry.Name())
		if !ok {
			continue
		}
		if _, ok := tables[id]; !ok {
			return true
		}
	}
	return false
}

func hasTableFiles(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".sst" {
			return true
		}
	}
	return false
}

// A writer can be appending a frame while we inspect it. Never move an
// active directory based on a short read. A stale lock after a crash also
// needs to be distinguished from a live owner.
func damagedManifest(dir string, cause error) error {
	if err := checkManifestOwner(dir); err != nil {
		return err
	}
	return fmt.Errorf("%w: %w", errDamagedManifest, cause)
}

// A new store may have only accepted writes, before its first native open.
// A retained tail or a transaction-only journal is not such a bootstrap.
func checkInitialJournal(ctx context.Context, dir string, key []byte) error {
	if err := storage.ValidateRecoveryBoundary(dir, 0); err != nil {
		return err
	}
	var last uint64
	err := storage.VisitWALEntriesAfterFromDirWithKey(ctx, dir, 0, key, func(entry storage.WALEntry) error {
		if entry.Sequence != last+1 || (entry.Operation != storage.OpEntityCommit && entry.Operation != storage.OpBufferedCommit) {
			return fmt.Errorf("journal does not prove a complete initial population at sequence %d", entry.Sequence)
		}
		last = entry.Sequence
		return nil
	})
	if err != nil {
		return err
	}
	if last == 0 {
		return fmt.Errorf("no complete journal records")
	}
	return nil
}
