package nornicdb

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const externalTestPassword = "external-password-at-least-sixteen-bytes"

func TestPersistentEncryptionDefaultRequiresExternalCredential(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new-store")
	_, err := Open(dir, DefaultConfig())
	require.ErrorContains(t, err, "password")
	_, statErr := os.Stat(dir)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestPersistentEncryptionDefaultUsesAES256(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	require.True(t, db.IsEncryptionEnabled())
	require.NoError(t, db.Close())
	require.NoError(t, storage.VerifyBadgerEncryptionKey(dir, mustReadStorageKey(t, dir, cfg)))
	_, err = os.Stat(filepath.Join(dir, passwordSaltFile))
	require.NoError(t, err)
	_, err = Open(dir, DefaultConfig())
	require.Error(t, err, "an encrypted store cannot silently reopen without its external key")

	reopened, err := Open(dir, cfg)
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
}

func TestPersistentEncryptionDefaultUsesExternalLocalMasterKey(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.EncryptionProvider = "local"
	cfg.Database.EncryptionMasterKey = "example-test-key-do-not-use-0001"
	cfg.Database.EncryptionKeyURI = "kms://local/external-test"
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	require.True(t, db.IsEncryptionEnabled())
	require.NoError(t, db.Close())
	_, err = os.Stat(filepath.Join(dir, providerKeyFile))
	require.NoError(t, err)
	require.Len(t, mustReadStorageKey(t, dir, cfg), 32)

	bad := DefaultConfig()
	bad.Database.EncryptionProvider = "local"
	bad.Database.EncryptionMasterKey = "short"
	badDir := filepath.Join(t.TempDir(), "bad")
	_, err = Open(badDir, bad)
	require.Error(t, err)
	_, statErr := os.Stat(badDir)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func mustReadStorageKey(t *testing.T, dir string, cfg *Config) []byte {
	t.Helper()
	copyCfg := *cfg
	copyCfg.Database.EncryptionEnabled = true
	key, err := ReadStorageEncryptionKey(dir, &copyCfg)
	require.NoError(t, err)
	require.Len(t, key, 32)
	return key
}

func TestExistingPlaintextStoreOpensWithoutMigration(t *testing.T) {
	dir := t.TempDir()
	plain := DefaultConfig()
	plain.Database.EncryptionMode = "plaintext"
	created, err := Open(dir, plain)
	require.NoError(t, err)
	require.False(t, created.IsEncryptionEnabled())
	require.NoError(t, created.Close())

	reopened, err := Open(dir, DefaultConfig())
	require.NoError(t, err)
	require.False(t, reopened.IsEncryptionEnabled())
	require.NoError(t, reopened.Close())
	withAvailableCredential := DefaultConfig()
	withAvailableCredential.Database.EncryptionPassword = externalTestPassword
	reopened, err = Open(dir, withAvailableCredential)
	require.NoError(t, err)
	require.False(t, reopened.IsEncryptionEnabled(), "an available credential alone must not migrate legacy plaintext")
	require.NoError(t, reopened.Close())
	_, err = os.Stat(filepath.Join(dir, passwordSaltFile))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestExistingPlaintextRejectsEncryptedOpenWithoutMutatingStore(t *testing.T) {
	dir := t.TempDir()
	plain := DefaultConfig()
	plain.Database.EncryptionMode = "plaintext"
	created, err := Open(dir, plain)
	require.NoError(t, err)
	require.NoError(t, created.Close())
	manifest := filepath.Join(dir, "MANIFEST")
	before, err := os.ReadFile(manifest)
	require.NoError(t, err)
	encrypted := DefaultConfig()
	encrypted.Database.EncryptionMode = "encrypted"
	encrypted.Database.EncryptionPassword = externalTestPassword
	_, err = Open(dir, encrypted)
	require.ErrorContains(t, err, "requires an authorized encryption migration")
	after, err := os.ReadFile(manifest)
	require.NoError(t, err)
	require.Equal(t, before, after)
	_, err = os.Stat(filepath.Join(dir, passwordSaltFile))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestExistingEncryptedRejectsWrongKeyBeforeMutatingStore(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	created, err := Open(dir, cfg)
	require.NoError(t, err)
	require.NoError(t, created.Close())
	manifest := filepath.Join(dir, "MANIFEST")
	before, err := os.ReadFile(manifest)
	require.NoError(t, err)
	bad := DefaultConfig()
	bad.Database.EncryptionPassword = "incorrect-external-password-long"
	_, err = Open(dir, bad)
	require.Error(t, err)
	after, err := os.ReadFile(manifest)
	require.NoError(t, err)
	require.Equal(t, before, after)
	reopened, err := Open(dir, cfg)
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
}

func TestEncryptedRootRecoversFromSnapshotAndWALAndReopens(t *testing.T) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "true")
	root := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Database.WALAutoCompactionEnabled = false
	db, err := Open(root, cfg)
	require.NoError(t, err)
	_, err = db.CreateNodeWithID(t.Context(), "before", []string{"Recovery"}, map[string]any{"value": 1})
	require.NoError(t, err)
	require.NoError(t, db.Close())
	key := mustReadStorageKey(t, root, cfg)
	native, err := storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: root, EncryptionKey: key})
	require.NoError(t, err)
	walDir := filepath.Join(root, "wal")
	wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, EncryptionKey: key})
	require.NoError(t, err)
	snapshotDir := filepath.Join(root, "snapshots")
	require.NoError(t, os.MkdirAll(snapshotDir, 0700))
	snapshotPath := filepath.Join(snapshotDir, "snapshot-00000000000000000001.json")
	require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), native, snapshotPath,
		storage.SnapshotOptions{Sequence: wal.Sequence(), EncryptionKey: key}))
	require.NoError(t, native.Close())
	require.NoError(t, wal.AppendWithDatabase(storage.OpCreateNode, storage.WALNodeData{
		Node: &storage.Node{ID: "after", Labels: []string{"Recovery"}, Properties: map[string]any{"value": 2}},
	}, "nornic"))
	require.NoError(t, wal.Close())
	require.NoError(t, os.WriteFile(filepath.Join(root, "MANIFEST"), []byte("corrupted native manifest"), 0600))
	recovered, err := Open(root, cfg)
	require.NoError(t, err)
	for _, id := range []string{"before", "after"} {
		_, err = recovered.GetNode(t.Context(), id)
		require.NoError(t, err)
	}
	require.NoError(t, recovered.Close())
	require.FileExists(t, filepath.Join(root, passwordSaltFile), "recovered store must retain the original external-key identity")
	reopened, err := Open(root, cfg)
	require.NoError(t, err)
	for _, id := range []string{"before", "after"} {
		_, err = reopened.GetNode(t.Context(), id)
		require.NoError(t, err)
	}
	require.NoError(t, reopened.Close())
}

func TestMemoryStoreDoesNotRequireExternalCredential(t *testing.T) {
	db, err := Open("", DefaultConfig())
	require.NoError(t, err)
	require.False(t, db.IsEncryptionEnabled())
	mc := multidb.DefaultConfig()
	mc.ValidateEncryptionOptions = db.ValidateDatabaseEncryptionOptions
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "memory_plain", Options: map[string]string{
			multidb.OptionStorageLayout: multidb.StorageShared,
			multidb.OptionEncryption:    multidb.EncryptionPlaintext,
		},
	}))
	require.ErrorIs(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "memory_aes", Options: map[string]string{
			multidb.OptionStorageLayout: multidb.StorageShared,
			multidb.OptionEncryption:    multidb.EncryptionAES256,
		},
	}), storage.ErrInvalidData)
	require.NoError(t, db.Close())
}

func TestExplicitPlaintextRejectsSuppliedKey(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database.EncryptionMode = "plaintext"
	cfg.Database.EncryptionPassword = externalTestPassword
	dir := filepath.Join(t.TempDir(), "contradictory")
	_, err := Open(dir, cfg)
	require.ErrorContains(t, err, "conflicts")
	_, statErr := os.Stat(dir)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestIsolatedCreationRejectsWeakExternalPassword(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database.EncryptionMode = "plaintext"
	db, err := Open(t.TempDir(), cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	db.config.Database.EncryptionPassword = "short"
	owner := db.IsolatedStoreConfig()
	require.NotNil(t, owner)
	err = owner.ValidateEncryption(map[string]string{multidb.OptionEncryption: multidb.EncryptionAES256}, true)
	require.ErrorContains(t, err, "at least 16 bytes")
}

func TestIsolatedStoresResolveDistinctExternalCredentialReferences(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Database.EncryptionCredentialRefs = map[string]string{
		"tenant_a": "external-tenant-a-password-with-entropy-0001",
		"tenant_b": "external-tenant-b-password-with-entropy-0002",
	}
	root := t.TempDir()
	db, err := Open(root, cfg)
	require.NoError(t, err)
	mc := multidb.DefaultConfig()
	mc.IsolatedStores = db.IsolatedStoreConfig()
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
	var isolatedKeys [][]byte
	for _, name := range []string{"tenant_a", "tenant_b"} {
		require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
			Name: name, Options: map[string]string{
				multidb.OptionStorageLayout:           multidb.StorageIsolated,
				multidb.OptionEncryption:              multidb.EncryptionAES256,
				multidb.OptionEncryptionCredentialRef: name,
			},
		}))
		store, err := manager.GetStorage(name)
		require.NoError(t, err)
		_, err = store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(name + ":secret"), Properties: map[string]any{"tenant": name}})
		require.NoError(t, err)
		options, err := manager.DatabaseOptions(name)
		require.NoError(t, err)
		require.Equal(t, name, options[multidb.OptionEncryptionCredentialRef])
		for _, value := range options {
			require.NotEqual(t, cfg.Database.EncryptionCredentialRefs[name], value, "catalog must not contain secret material")
		}
		info, err := manager.GetDatabase(name)
		require.NoError(t, err)
		isolatedConfig, err := isolatedEncryptionConfig(cfg, options)
		require.NoError(t, err)
		key, err := ReadStorageEncryptionKey(filepath.Join(storage.PreparedDatabasesDirectory(root), info.IsolatedStoreID), isolatedConfig)
		require.NoError(t, err)
		require.Len(t, key, 32)
		isolatedKeys = append(isolatedKeys, key)
	}
	require.NotEqual(t, isolatedKeys[0], isolatedKeys[1], "isolated stores must use distinct physical keys")
	require.ErrorIs(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "unknown_ref", Options: map[string]string{
			multidb.OptionStorageLayout:           multidb.StorageIsolated,
			multidb.OptionEncryption:              multidb.EncryptionAES256,
			multidb.OptionEncryptionCredentialRef: "unknown",
		},
	}), storage.ErrInvalidData)
	require.ErrorIs(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "shared_other_key", Options: map[string]string{
			multidb.OptionStorageLayout:           multidb.StorageShared,
			multidb.OptionEncryption:              multidb.EncryptionAES256,
			multidb.OptionEncryptionCredentialRef: "tenant_a",
		},
	}), storage.ErrInvalidData)
	require.NoError(t, db.Close())

	reopened, err := Open(root, cfg)
	require.NoError(t, err)
	reopenCfg := multidb.DefaultConfig()
	reopenCfg.IsolatedStores = reopened.IsolatedStoreConfig()
	reopenedManager, err := multidb.NewDatabaseManager(t.Context(), reopened.GetBaseStorageForManager(), reopenCfg)
	require.NoError(t, err)
	reopened.SetIsolatedStoresClose(reopenedManager.CloseIsolatedStores)
	for _, name := range []string{"tenant_a", "tenant_b"} {
		store, err := reopenedManager.GetStorage(name)
		require.NoError(t, err)
		node, err := store.GetNode(t.Context(), storage.NodeID(name+":secret"))
		require.NoError(t, err)
		require.Equal(t, name, node.Properties["tenant"])
	}
	require.NoError(t, reopened.Close())
}

func TestIsolatedAndSharedEncryptionOptions(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Database.WALSnapshotInterval = 20 * time.Millisecond
	rootDir := t.TempDir()
	db, err := Open(rootDir, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	mc := multidb.DefaultConfig()
	mc.IsolatedStores = db.IsolatedStoreConfig()
	require.NotNil(t, mc.IsolatedStores)
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)

	for _, name := range []string{"shared_one", "shared_two"} {
		options := map[string]string{
			multidb.OptionStorageLayout: multidb.StorageShared,
			multidb.OptionEncryption:    multidb.EncryptionAES256,
		}
		if name == "shared_two" {
			options[multidb.OptionEncryptionProvider] = "password"
			options[multidb.OptionRecoverySnapshotEncryptionSuite] = "aes-256-gcm"
		}
		require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
			Name: name, Options: options,
		}))
		shared, err := manager.GetStorage(name)
		require.NoError(t, err)
		_, err = shared.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(name + ":visible"), Properties: map[string]any{"owner": name}})
		require.NoError(t, err)
		got, err := shared.GetNode(t.Context(), storage.NodeID(name+":visible"))
		require.NoError(t, err)
		require.Equal(t, name, got.Properties["owner"])
	}
	firstShared, err := manager.GetStorage("shared_one")
	require.NoError(t, err)
	_, err = firstShared.GetNode(t.Context(), "shared_two:visible")
	require.ErrorIs(t, err, storage.ErrNotFound)
	require.ErrorIs(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "bad_shared", Options: map[string]string{
			multidb.OptionStorageLayout: multidb.StorageShared,
			multidb.OptionEncryption:    multidb.EncryptionPlaintext,
		},
	}), storage.ErrInvalidData)
	require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "isolated_aes", Options: map[string]string{
			multidb.OptionEncryption:                      multidb.EncryptionAES256,
			multidb.OptionRecoverySnapshotEncryptionSuite: "xchacha20-poly1305",
		},
	}))
	prepared, err := os.ReadDir(storage.PreparedDatabasesDirectory(rootDir))
	require.NoError(t, err)
	require.Len(t, prepared, 1)
	isolatedDir := filepath.Join(storage.PreparedDatabasesDirectory(rootDir), prepared[0].Name())
	isolatedKey := mustReadStorageKey(t, isolatedDir, cfg)
	require.NotEqual(t, mustReadStorageKey(t, rootDir, cfg), isolatedKey,
		"new isolated stores must not reuse the root physical key")
	isolated, err := manager.GetStorage("isolated_aes")
	require.NoError(t, err)
	_, err = isolated.CreateNode(t.Context(), &storage.Node{ID: "isolated_aes:secret", Properties: map[string]any{"secret": "private"}})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		paths, _ := filepath.Glob(filepath.Join(isolatedDir, "snapshots", "snapshot-*.json"))
		for _, path := range paths {
			data, readErr := os.ReadFile(path)
			if readErr == nil && len(data) >= 29 && bytes.Equal(data[:4], []byte("NDSE")) && data[4] == 2 &&
				!bytes.Equal(data[5:25], make([]byte, 20)) && binary.LittleEndian.Uint32(data[25:29]) == 64<<10 {
				snapshot, loadErr := storage.LoadSnapshotWithKey(t.Context(), path, isolatedKey)
				if loadErr == nil && len(snapshot.Nodes) > 0 {
					return true
				}
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)
	backup := filepath.Join(t.TempDir(), "all-stores.ndb")
	require.NoError(t, manager.WithBackupCatalog(t.Context(), func(catalog multidb.BackupCatalog) error {
		return catalog.Write(t.Context(), backup, nil)
	}))
	require.NoError(t, db.Close())
	originalReopened, err := Open(rootDir, cfg)
	require.NoError(t, err)
	reopenCfg := multidb.DefaultConfig()
	reopenCfg.IsolatedStores = originalReopened.IsolatedStoreConfig()
	reopenedManager, err := multidb.NewDatabaseManager(t.Context(), originalReopened.GetBaseStorageForManager(), reopenCfg)
	require.NoError(t, err)
	originalReopened.SetIsolatedStoresClose(reopenedManager.CloseIsolatedStores)
	for _, name := range []string{"shared_one", "shared_two"} {
		shared, err := reopenedManager.GetStorage(name)
		require.NoError(t, err)
		got, err := shared.GetNode(t.Context(), storage.NodeID(name+":visible"))
		require.NoError(t, err)
		require.Equal(t, name, got.Properties["owner"])
	}
	require.True(t, originalReopened.IsEncryptionEnabled())
	require.Equal(t, mustReadStorageKey(t, rootDir, cfg),
		mustReadStorageKey(t, originalReopened.config.Database.DataDir, cfg))
	require.NoError(t, originalReopened.Close())
	restoredRoot := filepath.Join(t.TempDir(), "restored")
	require.ErrorContains(t, multidb.RestoreDatabaseBackupWithKey(t.Context(), backup, restoredRoot,
		func(stage string) ([]byte, error) { return InitializeNewStorageEncryption(stage, cfg) }), "requires isolated encryption settings",
		"legacy one-key restore must reject independent isolated keys")
	require.NoError(t, multidb.RestoreDatabaseBackupWithStoreKeys(t.Context(), backup, restoredRoot, nil,
		func(stage string) ([]byte, error) { return InitializeNewStorageEncryption(stage, cfg) },
		func(stage string, options map[string]string) ([]byte, error) {
			return InitializeIsolatedStorageEncryption(stage, cfg, options)
		}))
	restored, err := Open(restoredRoot, cfg)
	require.NoError(t, err)
	restoreCfg := multidb.DefaultConfig()
	restoreCfg.IsolatedStores = restored.IsolatedStoreConfig()
	restoredManager, err := multidb.NewDatabaseManager(t.Context(), restored.GetBaseStorageForManager(), restoreCfg)
	require.NoError(t, err)
	restored.SetIsolatedStoresClose(restoredManager.CloseIsolatedStores)
	restoredStore, err := restoredManager.GetStorage("isolated_aes")
	require.NoError(t, err)
	got, err := restoredStore.GetNode(t.Context(), "isolated_aes:secret")
	require.NoError(t, err)
	require.Equal(t, "private", got.Properties["secret"])
	require.NoError(t, restored.Close())
	require.ErrorIs(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "weak_provider", Options: map[string]string{
			multidb.OptionEncryption:         multidb.EncryptionAES256,
			multidb.OptionEncryptionProvider: "local",
		},
	}), storage.ErrInvalidData)
	require.ErrorIs(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "missing_kms_region", Options: map[string]string{
			multidb.OptionEncryption:         multidb.EncryptionAES256,
			multidb.OptionEncryptionProvider: "aws-kms",
			multidb.OptionEncryptionKeyURI:   "arn:aws:kms:us-east-1:123456789012:key/other",
		},
	}), storage.ErrInvalidData)
	require.ErrorIs(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "unsupported_backup", Options: map[string]string{
			"backupEncryptionSuite": "xchacha20-poly1305",
		},
	}), storage.ErrInvalidData)
}

func TestIsolatedSnapshotSuiteNonceFormats(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Database.WALSnapshotInterval = 20 * time.Millisecond
	root := t.TempDir()
	db, err := Open(root, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	mc := multidb.DefaultConfig()
	mc.IsolatedStores = db.IsolatedStoreConfig()
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
	for _, tc := range []struct {
		name, suite string
		version     byte
		prefix      int
	}{
		{"aes_snapshot", "aes-256-gcm", 1, 8},
		{"xchacha_snapshot", "xchacha20-poly1305", 2, 20},
	} {
		require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
			Name: tc.name, Options: map[string]string{
				multidb.OptionEncryption:                      multidb.EncryptionAES256,
				multidb.OptionRecoverySnapshotEncryptionSuite: tc.suite,
			},
		}))
		info, err := manager.GetDatabase(tc.name)
		require.NoError(t, err)
		storeDir := filepath.Join(storage.PreparedDatabasesDirectory(root), info.IsolatedStoreID)
		storeKey := mustReadStorageKey(t, storeDir, cfg)
		require.Len(t, storeKey, 32)
		store, err := manager.GetStorage(tc.name)
		require.NoError(t, err)
		_, err = store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(tc.name + ":nonce"), Properties: map[string]any{"value": tc.name}})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			paths, _ := filepath.Glob(filepath.Join(storeDir, "snapshots", "snapshot-*.json"))
			for _, path := range paths {
				data, readErr := os.ReadFile(path)
				headerLen := 4 + 1 + tc.prefix + 4
				if readErr != nil || len(data) < headerLen || !bytes.Equal(data[:4], []byte("NDSE")) || data[4] != tc.version {
					continue
				}
				if bytes.Equal(data[5:5+tc.prefix], make([]byte, tc.prefix)) ||
					binary.LittleEndian.Uint32(data[headerLen-4:headerLen]) != 64<<10 {
					continue
				}
				loaded, loadErr := storage.LoadSnapshotWithKey(t.Context(), path, storeKey)
				if loadErr == nil && len(loaded.Nodes) > 0 {
					return true
				}
			}
			return false
		}, 5*time.Second, 20*time.Millisecond, "selected %s suite must produce a readable %d-byte nonce", tc.suite, tc.prefix+4)
	}
}
