package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRestoreNativeBackupCommand(t *testing.T) {
	t.Setenv("NORNICDB_ENCRYPTION_MODE", "plaintext")
	root := t.TempDir()
	source, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(filepath.Join(root, "source")))
	require.NoError(t, err)
	_, err = source.CreateNode(t.Context(), &storage.Node{ID: "shared:retained", Labels: []string{"Retained"}})
	require.NoError(t, err)
	backup := filepath.Join(root, "shared.backup")
	require.NoError(t, source.Backup(backup))
	destination := filepath.Join(root, "restored")
	t.Chdir(root)
	execute := func() error {
		manager, err := newCommandLocalizer()
		require.NoError(t, err)
		command := newTestAdminRoot(manager)
		command.SetArgs([]string{"database", "restore", "./shared.backup", "--data-dir", "./restored"})
		return command.ExecuteContext(t.Context())
	}
	require.NoError(t, execute())
	require.ErrorIs(t, execute(), os.ErrExist)
	restored, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(destination))
	require.NoError(t, err)
	node, err := restored.GetNode(t.Context(), "shared:retained")
	require.NoError(t, err)
	require.Equal(t, []string{"Retained"}, node.Labels)
}

func TestRestoreLegacyNativeBackupRequiresExplicitFlag(t *testing.T) {
	t.Setenv("NORNICDB_ENCRYPTION_MODE", "plaintext")
	root := t.TempDir()
	source, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(filepath.Join(root, "source")))
	require.NoError(t, err)
	_, err = source.CreateNode(t.Context(), &storage.Node{ID: "shared:legacy", Labels: []string{"Legacy"}})
	require.NoError(t, err)
	var framed bytes.Buffer
	require.NoError(t, source.BackupTo(t.Context(), &framed))
	const prefix = "NDB-NATIVE-V2\n"
	require.True(t, bytes.HasPrefix(framed.Bytes(), []byte(prefix)))
	raw := framed.Bytes()[len(prefix) : framed.Len()-64]
	path := filepath.Join(root, "legacy.backup")
	require.NoError(t, os.WriteFile(path, raw, 0600))
	destination := filepath.Join(root, "restored")
	execute := func(allow bool) (string, error) {
		manager, err := newCommandLocalizer()
		require.NoError(t, err)
		command := newTestAdminRoot(manager)
		var stderr bytes.Buffer
		command.SetErr(&stderr)
		args := []string{"--data-dir", destination, "database", "restore", path}
		if allow {
			args = append(args, "--allow-legacy-unframed-backup")
		}
		command.SetArgs(args)
		err = command.ExecuteContext(t.Context())
		return stderr.String(), err
	}
	_, err = execute(false)
	require.ErrorContains(t, err, "completion proof")
	require.NoDirExists(t, destination)
	warning, err := execute(true)
	require.NoError(t, err)
	require.Contains(t, warning, "WARNING: An unframed legacy native backup has no completion proof")
	restored, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(destination))
	require.NoError(t, err)
	_, err = restored.GetNode(t.Context(), "shared:legacy")
	require.NoError(t, err)
}

func TestEncryptedAdminStorageCommands(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	settingsFile := filepath.Join(dir, "server.yaml")
	require.NoError(t, os.WriteFile(settingsFile, []byte("database:\n  encryption_enabled: true\n  encryption_password: synthetic-admin-password\n"), 0600))
	settings, err := config.LoadFromFile(settingsFile)
	require.NoError(t, err)
	key, err := nornicdb.InitializeStorageEncryption(data, settings)
	require.NoError(t, err)
	engine, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(
		storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: data, EncryptionKey: key}),
	)
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "shared:kept", Labels: []string{"Kept"}})
	require.NoError(t, err)
	backup := filepath.Join(dir, "encrypted-source.backup")
	require.NoError(t, engine.Backup(backup))
	csv := filepath.Join(dir, "nodes.csv")
	require.NoError(t, os.WriteFile(csv, []byte(":ID\na\n"), 0600))
	execute := func(args ...string) (string, error) {
		manager, err := newCommandLocalizer()
		require.NoError(t, err)
		root := newTestAdminRoot(manager)
		var output bytes.Buffer
		root.SetOut(&output)
		root.SetArgs(append([]string{"--config", settingsFile}, args...))
		err = root.ExecuteContext(t.Context())
		return strings.TrimSpace(output.String()), err
	}
	id, err := execute("--data-dir", data, "database", "import", "full", "staged", "--stage", "--nodes", "Item="+csv)
	require.NoError(t, err)
	stage, _, err := storage.ReadPreparedDatabase(data, id, "staged")
	require.NoError(t, err)
	require.Error(t, storage.VerifyBadgerEncryptionKey(stage, nil))
	require.NoError(t, storage.VerifyBadgerEncryptionKey(stage, key))
	require.NoError(t, engine.Close())
	_, err = execute("--data-dir", data, "database", "check-ids")
	require.NoError(t, err)
	restored := filepath.Join(dir, "restored")
	_, err = execute("--data-dir", restored, "database", "restore", backup)
	require.NoError(t, err)
	restoredKey, err := nornicdb.ReadStorageEncryptionKey(restored, settings)
	require.NoError(t, err)
	require.NotEqual(t, key, restoredKey)
	require.Error(t, storage.VerifyBadgerEncryptionKey(restored, nil))
	result, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(
		storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: restored, EncryptionKey: restoredKey}),
	)
	require.NoError(t, err)
	_, err = result.GetNode(t.Context(), "shared:kept")
	require.NoError(t, err)
}

func TestXChaChaAdminReadsIndependentIsolatedCredential(t *testing.T) {
	for _, layout := range []string{"default", "projected"} {
		t.Run(layout, func(t *testing.T) {
			checkIndependentAdminStore(t, layout == "projected")
		})
	}
}

func checkIndependentAdminStore(t *testing.T, projected bool) {
	t.Helper()
	root := t.TempDir()
	cfg := nornicdb.DefaultConfig()
	cfg.Database.EncryptionPassword = "external-root-admin-test-password-long"
	cfg.Database.EncryptionSuite = storage.BadgerEncryptionXChaCha20Poly1305
	cfg.Database.EncryptionCredentialRefs = map[string]string{"tenant": "external-tenant-admin-test-password-long"}
	db, err := nornicdb.Open(root, cfg)
	require.NoError(t, err)
	mc := multidb.DefaultConfig()
	mc.IsolatedStores = db.IsolatedStoreConfig()
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
	options := map[string]string{
		multidb.OptionStorageLayout:           multidb.StorageIsolated,
		multidb.OptionEncryption:              multidb.EncryptionXChaCha20Poly1305,
		multidb.OptionEncryptionCredentialRef: "tenant",
	}
	if projected {
		options[multidb.OptionProjected] = "true"
	}
	require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "tenant", Options: options,
	}))
	store, err := manager.GetStorage("tenant")
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{ID: "tenant:record", Labels: []string{"Doc"}, Properties: map[string]any{"value": "present"}})
	require.NoError(t, err)
	require.NoError(t, db.Close())

	t.Setenv("NORNICDB_ENCRYPTION_MODE", "encrypted")
	t.Setenv("NORNICDB_ENCRYPTION_SUITE", storage.BadgerEncryptionXChaCha20Poly1305)
	t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", cfg.Database.EncryptionPassword)
	t.Setenv("NORNICDB_ENCRYPTION_CREDENTIAL_REFS_JSON", `{"tenant":"external-tenant-admin-test-password-long"}`)
	configPath := filepath.Join(t.TempDir(), "admin.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("database:\n  encryption_mode: encrypted\n"), 0600))
	execute := func(t *testing.T, args ...string) error {
		t.Helper()
		localizer, err := newCommandLocalizer()
		require.NoError(t, err)
		command := newTestAdminRoot(localizer)
		command.SetArgs(append([]string{"--config", configPath, "--data-dir", root}, args...))
		return command.ExecuteContext(t.Context())
	}
	t.Run("check", func(t *testing.T) {
		require.NoError(t, execute(t, "database", "check-ids"))
	})
	t.Run("repair", func(t *testing.T) {
		require.NoError(t, execute(t, "database", "check-ids", "--repair"))
	})
	t.Run("export", func(t *testing.T) {
		exported := filepath.Join(t.TempDir(), "csv")
		require.NoError(t, execute(t, "database", "export", "neo4j-csv", "tenant", "--to-path", exported))
		nodes, err := os.ReadFile(filepath.Join(exported, "nodes.csv"))
		require.NoError(t, err)
		require.Contains(t, string(nodes), "present")
	})
}
