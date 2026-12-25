package search

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// writeRelationshipSnapshot owns both regular saves and migrated snapshots.
// The exclusive temporary file is in the destination directory, so a stale
// fixed-name symlink cannot redirect writes and a successful rename is atomic.
// In an encrypted store the snapshot is sealed (relationship_snapshot_seal.go).
func writeRelationshipSnapshot(path string, snapshot *relationshipVectorsFile, perm os.FileMode, syncDirectory func(string) error, cipher *storage.SearchCheckpointCipher) error {
	canonical, err := security.AbsCanonicalFilePath(path)
	if err != nil {
		return err
	}
	// The first save can come before any other file of the database's search state.
	if err := security.EnsureRootedParent(canonical, 0o755); err != nil {
		return err
	}
	dir := filepath.Dir(canonical)
	file, err := os.CreateTemp(dir, ".relationship-vectors-*.tmp")
	if err != nil {
		return err
	}
	temp := file.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = security.RemoveRootedPath(temp)
		}
	}()
	if err = file.Chmod(perm.Perm()); err == nil {
		err = writeRelationshipFile(file, snapshot, cipher)
	}
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = security.RenameRootedFile(temp, canonical); err != nil {
		return err
	}
	renamed = true
	if err = syncDirectory(dir); err != nil {
		return fmt.Errorf("sync relationship snapshot directory: %w", err)
	}
	return nil
}

// ErrRelationshipSnapshotUpgradeRequired means a persisted relationship
// snapshot still uses the historical gob format.
var ErrRelationshipSnapshotUpgradeRequired = errors.New("relationship snapshot upgrade required; back up the data and restart with --upgrade-storage")

// UpgradeRelationshipSnapshot converts a historical (gob) relationship-vector
// snapshot to MessagePack when authorized. A file of today's form is recognised
// by its first bytes and not read further: its content is checked by the service
// that uses it. syncDirectory may be nil to use the platform's default directory
// durability operation. A successful rename followed by a failed sync is retried
// on the next call. The caller must stop services writing the file before
// conversion. A missing file is a no-op; an unauthorized gob file returns
// ErrRelationshipSnapshotUpgradeRequired and remains unchanged. A gob file that is
// damaged and a file of no known form return ErrSavedFileRejected and remain
// unchanged. Damage behind the first bytes of today's form is not looked for here:
// the service finds it when it reads the file, and makes the vectors again.
//
//	err := UpgradeRelationshipSnapshot("data/search/nornic/bm25.v2.relationships", true, nil)
func UpgradeRelationshipSnapshot(path string, allowUpgrade bool, syncDirectory func(string) error) error {
	if syncDirectory == nil {
		syncDirectory = storage.SyncDir
	}
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return err
	}
	var stored relationshipVectorsFile
	form, err := relationshipFileFormOf(file.File)
	if err == nil && (form == relationshipFileGob || form == relationshipFileUnknown) {
		stored, err = decodeRelationshipFile(file.File, path, form, nil)
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if form != relationshipFileGob {
		canonical, err := security.AbsCanonicalFilePath(path)
		if err != nil {
			return err
		}
		if err := syncDirectory(filepath.Dir(canonical)); err != nil {
			return fmt.Errorf("sync relationship snapshot directory: %w", err)
		}
		return nil
	}
	if !allowUpgrade {
		return fmt.Errorf("%w: %s", ErrRelationshipSnapshotUpgradeRequired, path)
	}
	return writeRelationshipSnapshot(path, &stored, info.Mode(), syncDirectory, nil)
}

// convertRelationshipSnapshotDir handles the offline converter's direct and
// generation layouts. Search generation selection belongs to the DB owner.
func convertRelationshipSnapshotDir(dbDir string) error {
	entries, err := os.ReadDir(dbDir)
	if err != nil {
		return err
	}
	dirs := []string{dbDir}
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "g-") && len(entry.Name()) == 18 {
			dirs = append(dirs, filepath.Join(dbDir, entry.Name()))
		}
	}
	for _, dir := range dirs {
		path := filepath.Join(dir, "bm25.v2"+relationshipVectorsFileSuffix)
		if err := UpgradeRelationshipSnapshot(path, true, nil); err != nil {
			return fmt.Errorf("relationship vectors %s: %w", path, err)
		}
	}
	return nil
}
