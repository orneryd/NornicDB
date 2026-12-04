package multidb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// RestoreDatabaseBackup restores a native single-store file or a full archive
// into a new data directory. All stores are verified before the directory is
// made available. A restore never replaces an existing installation.
func RestoreDatabaseBackup(ctx context.Context, source, destination string) error {
	return RestoreDatabaseBackupWithKey(ctx, source, destination, nil)
}

// RestoreDatabaseBackupWithKey provisions the destination's key inside the
// temporary data root. Every restored native store opens with that key.
func RestoreDatabaseBackupWithKey(ctx context.Context, source, destination string, initializeKey func(string) ([]byte, error)) (result error) {
	return RestoreDatabaseBackupWithKeys(ctx, source, destination, nil, initializeKey)
}

// RestoreDatabaseBackupWithKeys reads an optional encrypted backup using its
// own key, independently of key provisioning for the destination store.
func RestoreDatabaseBackupWithKeys(ctx context.Context, source, destination string, backupKey []byte, initializeKey func(string) ([]byte, error)) (result error) {
	return RestoreDatabaseBackupWithStoreKeys(ctx, source, destination, backupKey, initializeKey, nil)
}

// RestoreDatabaseBackupWithStoreKeys also provisions keys for independently
// encrypted isolated stores. The callback receives only nonsecret catalog
// options; credentials must come from the caller's external configuration.
func RestoreDatabaseBackupWithStoreKeys(ctx context.Context, source, destination string, backupKey []byte, initializeKey func(string) ([]byte, error), initializeStoreKey func(string, map[string]string) ([]byte, error)) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	destination, err := security.AbsCanonicalFilePath(destination)
	if err != nil {
		return err
	}
	if err := requireNewDataDirectory(destination); err != nil {
		return err
	}
	file, err := security.OpenRootedFile(source, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	archive, err := storage.ReadDatabaseBackupArchive(file.File)
	if err != nil {
		return err
	}
	parent := filepath.Dir(destination)
	stage, err := os.MkdirTemp(parent, ".nornicdb-restore-")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, os.RemoveAll(stage)) }()
	var key []byte
	if initializeKey != nil {
		key, err = initializeKey(stage)
		if err != nil {
			return err
		}
	}
	if archive != nil && archive.RequiresEncryption && len(key) == 0 {
		return errors.New("database backup requires encryption settings for the restored data directory")
	}

	var root io.Reader = file
	if archive != nil {
		member, err := archive.OpenMember("", backupKey)
		if err != nil {
			return err
		}
		defer member.Close()
		root = member
	} else {
		sealed, err := storage.IsSealedNativeBackup(file)
		if err != nil {
			return err
		}
		if sealed {
			root, err = storage.OpenSealedNativeBackup(file, backupKey)
			if err != nil {
				return err
			}
		}
	}
	var catalog DatabaseManager
	if err := restoreNativeStore(ctx, stage, key, root, func(engine *storage.BadgerEngine) error {
		catalog.inner, catalog.config = engine, DefaultConfig()
		_, err := catalog.loadMetadata(ctx)
		catalog.inner = nil
		return err
	}); err != nil {
		return fmt.Errorf("restoring root database store: %w", err)
	}
	if err := restoreDedicatedStores(ctx, stage, key, backupKey, &catalog, archive, initializeStoreKey); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := storage.SyncDir(stage); err != nil {
		return err
	}
	if err := requireNewDataDirectory(destination); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := security.RenameRootedFile(stage, destination); err != nil {
		return err
	}
	return storage.SyncDir(parent)
}

func requireNewDataDirectory(path string) error {
	_, err := os.Lstat(path)
	if err == nil {
		return fmt.Errorf("restore data directory already exists: %w", os.ErrExist)
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func restoreDedicatedStores(ctx context.Context, stage string, key, backupKey []byte, catalog *DatabaseManager, archive *storage.DatabaseBackupArchive, initializeStoreKey func(string, map[string]string) ([]byte, error)) error {
	restored := map[string]bool{}
	for name, database := range catalog.databases {
		if database == nil || database.IsolatedStoreID == "" || catalog.pendingDrops[name] {
			continue
		}
		id := database.IsolatedStoreID
		if archive == nil || archive.Stores[id] == nil || restored[id] {
			return fmt.Errorf("backup is missing the store for database %q: %w", name, storage.ErrInvalidData)
		}
		storeKey := key
		if database.Options[OptionEncryption] != "" {
			if initializeStoreKey == nil {
				return fmt.Errorf("restoring database %q requires isolated encryption settings: %w", name, storage.ErrInvalidData)
			}
			dir, err := storage.PreparedDatabaseDirectory(stage, id)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(dir, 0700); err != nil {
				return err
			}
			storeKey, err = initializeStoreKey(dir, database.Options)
			if err != nil {
				return fmt.Errorf("restoring database %q encryption: %w", name, err)
			}
		}
		if err := restoreDedicatedStore(ctx, stage, name, id, storeKey, backupKey, archive, database.Options[OptionProjected] == "true"); err != nil {
			return fmt.Errorf("restoring database %q: %w", name, err)
		}
		restored[id] = true
	}
	if archive != nil && len(restored) != len(archive.Stores)-1 {
		return fmt.Errorf("backup contains stores outside its catalog: %w", storage.ErrInvalidData)
	}
	return nil
}

func restoreDedicatedStore(ctx context.Context, stage, name, id string, key, backupKey []byte, archive *storage.DatabaseBackupArchive, projected bool) error {
	dir, err := storage.PreparedDatabaseDirectory(stage, id)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	src, err := archive.OpenMember(id, backupKey)
	if err != nil {
		return err
	}
	defer src.Close()
	graph := storage.PreparedDatabase{Database: name}
	if err := restoreNativeStore(ctx, dir, key, src, func(engine *storage.BadgerEngine) error {
		view := storage.NewNamespacedEngine(engine, name)
		nodes, nodeErr := view.NodeCount(ctx)
		edges, edgeErr := view.EdgeCount(ctx)
		graph.Nodes, graph.Relationships = nodes, edges
		return errors.Join(nodeErr, edgeErr)
	}, projected); err != nil {
		return err
	}
	return storage.SealPreparedDatabase(dir, graph)
}

func restoreNativeStore(ctx context.Context, dir string, key []byte, src io.Reader, inspect func(*storage.BadgerEngine) error, projected ...bool) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	selected := len(projected) != 0 && projected[0]
	cipher := ""
	if len(key) != 0 {
		cipher, err = storage.ReadBadgerEncryptionSuite(dir, key)
		if err != nil {
			return err
		}
	}
	engine, err := storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: dir, HighPerformance: true, EncryptionKey: key, EncryptionSuite: cipher, Projected: selected, AllowLegacyRestore: true})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, engine.Close()) }()
	// A historical native stream has no completion marker. It is safe to
	// inspect while creating a new offline directory, never as a live replacement.
	if err := engine.RestoreLegacyFrom(ctx, src); err != nil {
		return err
	}
	if err := inspect(engine); err != nil {
		return err
	}
	return engine.Sync()
}
