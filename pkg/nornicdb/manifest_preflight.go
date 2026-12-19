package nornicdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/storage"
)

var errDamagedManifest = errors.New("damaged MANIFEST")

// Badger creates an absent MANIFEST and removes tables outside its last
// complete record. Reject that destructive open before it can discard the
// only copy of a store. New directories have no native or recovery files.
func checkRecoveryPrimary(dir string, published bool) error {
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
		if readErr == nil && (end != info.Size() || len(manifest.Tables) == 0 && hasTableFiles(dir)) {
			return damagedManifest(dir, fmt.Errorf("incomplete MANIFEST at byte %d", end))
		}
	case errors.Is(err, os.ErrNotExist):
		entries, listErr := os.ReadDir(dir)
		if listErr != nil && !errors.Is(listErr, os.ErrNotExist) {
			return listErr
		}
		if published || hasRecoverableArtifacts(dir) {
			return damagedManifest(dir, err)
		}
		for _, entry := range entries {
			switch filepath.Ext(entry.Name()) {
			case ".sst", ".vlog", ".mem":
				return damagedManifest(dir, err)
			}
		}
	default:
		return err
	}
	return nil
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
