package server

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/adminimport"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestFineGrainedPreparedDatabasePublication(t *testing.T) {
	var databaseConfig *nornicdb.Config
	server, users := setupTestServerWithDatabaseConfig(t, func(cfg *nornicdb.Config) { databaseConfig = cfg }, nil)
	require.NoError(t, server.initializeFineGrainedRuntime(t.Context()))
	router := server.buildRouter()
	nodes := filepath.Join(t.TempDir(), "nodes.csv")
	require.NoError(t, os.WriteFile(nodes, []byte(":ID\na\n"), 0600))
	key, err := nornicdb.ReadStorageEncryptionKey(databaseConfig.Database.DataDir, databaseConfig)
	require.NoError(t, err)
	id, _, err := adminimport.StageFullWithKey(t.Context(), databaseConfig.Database.DataDir, adminimport.Options{
		DatabaseName: "prepared", NodeSources: []string{"Item=" + nodes},
	}, key)
	require.NoError(t, err)
	for _, actor := range []struct {
		name string
		code int
	}{{"reader", http.StatusForbidden}, {"admin", http.StatusOK}} {
		body := []byte(`{"database":"prepared","import_id":"` + id + `"}`)
		req := httptest.NewRequest(http.MethodPost, "/admin/databases/imports/publish", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+getAuthToken(t, users, actor.name))
		req.Header.Set("Content-Type", "application/json")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		require.Equal(t, actor.code, out.Code, out.Body.String())
		require.Equal(t, actor.code == http.StatusOK, server.dbManager.Exists("prepared"))
	}
}

func TestIsolatedStoreCorruptionRecovery(t *testing.T) {
	t.Run("corrupt manifest", func(t *testing.T) { checkIsolatedStoreRecovery(t, false, false, false, false, "") })
	t.Run("missing manifest", func(t *testing.T) { checkIsolatedStoreRecovery(t, true, false, false, false, "") })
	t.Run("encrypted store", func(t *testing.T) { checkIsolatedStoreRecovery(t, false, true, false, false, "aes-256") })
	t.Run("experimental encrypted store", func(t *testing.T) { checkIsolatedStoreRecovery(t, false, true, true, false, "aes-256") })
	t.Run("projected encrypted store", func(t *testing.T) { checkIsolatedStoreRecovery(t, false, true, false, true, "aes-256") })
	t.Run("projected experimental encrypted store", func(t *testing.T) { checkIsolatedStoreRecovery(t, false, true, true, true, "aes-256") })
	t.Run("XChaCha store", func(t *testing.T) { checkIsolatedStoreRecovery(t, false, true, false, false, "xchacha20-poly1305") })
	t.Run("experimental XChaCha store", func(t *testing.T) { checkIsolatedStoreRecovery(t, false, true, true, false, "xchacha20-poly1305") })
}

func TestCreateDatabaseExperimentalLayout(t *testing.T) {
	server, users := setupTestServerWithDatabaseConfig(t, func(cfg *nornicdb.Config) {
		cfg.Database.EncryptionMode = "encrypted"
		cfg.Database.EncryptionPassword = "layout-test-external-password-long"
	}, nil)
	token := "Bearer " + getAuthToken(t, users, "admin")
	for _, statement := range []string{
		"CREATE DATABASE trial OPTIONS {layout: 'experimental'}",
		"CREATE DATABASE ordinary OPTIONS {layout: 'standard', storage: 'shared'}",
		"CREATE DATABASE implicit",
	} {
		require.Empty(t, postStatement(t, server, "system", statement, token).Errors)
	}
	options, err := server.dbManager.DatabaseOptions("trial")
	require.NoError(t, err)
	require.Equal(t, multidb.LayoutExperimental, options[multidb.OptionPhysicalLayout])
	require.Equal(t, multidb.StorageIsolated, options[multidb.OptionStorageLayout])
	options, err = server.dbManager.DatabaseOptions("ordinary")
	require.NoError(t, err)
	require.Equal(t, multidb.LayoutStandard, options[multidb.OptionPhysicalLayout])
	options, err = server.dbManager.DatabaseOptions("implicit")
	require.NoError(t, err)
	require.Equal(t, multidb.StorageIsolated, options[multidb.OptionStorageLayout])
	for _, statement := range []string{
		"CREATE DATABASE badlayout OPTIONS {layout: 'unknown'}",
		"CREATE DATABASE badlayout OPTIONS {layout: 'experimental', storage: 'shared'}",
		"ALTER DATABASE trial SET OPTION layout 'standard'",
		"ALTER DATABASE trial REMOVE OPTION layout",
	} {
		require.NotEmpty(t, postStatement(t, server, "system", statement, token).Errors)
	}
	require.False(t, server.dbManager.Exists("badlayout"))
}

func TestCreateDatabaseProjectedOptionIsImmutable(t *testing.T) {
	server, users := setupTestServerWithDatabaseConfig(t, func(cfg *nornicdb.Config) {
		cfg.Database.EncryptionMode = "encrypted"
		cfg.Database.EncryptionPassword = "projection-test-external-password-long"
	}, nil)
	token := "Bearer " + getAuthToken(t, users, "admin")
	for _, statement := range []string{
		"CREATE DATABASE projected_on OPTIONS {projected: true}",
		"CREATE DATABASE projected_off OPTIONS {projected: false}",
		"CREATE DATABASE projected_default",
	} {
		require.Empty(t, postStatement(t, server, "system", statement, token).Errors, statement)
	}
	for name, want := range map[string]string{"projected_on": "true", "projected_off": "false"} {
		options, err := server.dbManager.DatabaseOptions(name)
		require.NoError(t, err)
		require.Equal(t, want, options[multidb.OptionProjected])
		require.Equal(t, multidb.StorageIsolated, options[multidb.OptionStorageLayout])
	}
	options, err := server.dbManager.DatabaseOptions("projected_default")
	require.NoError(t, err)
	require.Equal(t, "", options[multidb.OptionProjected])
	for _, statement := range []string{
		"CREATE DATABASE projected_invalid OPTIONS {projected: 'yes'}",
		"CREATE DATABASE projected_shared OPTIONS {projected: true, storage: 'shared'}",
		"ALTER DATABASE projected_on SET OPTION projected false",
		"ALTER DATABASE projected_on REMOVE OPTION projected",
	} {
		require.NotEmpty(t, postStatement(t, server, "system", statement, token).Errors, statement)
	}
	require.False(t, server.dbManager.Exists("projected_invalid"))
	require.False(t, server.dbManager.Exists("projected_shared"))
}

func TestCreateDatabaseEncryptionOptionsSurviveReopen(t *testing.T) {
	root := t.TempDir()
	settings := func() *nornicdb.Config {
		cfg := nornicdb.DefaultConfig()
		cfg.Auth.Enabled = false
		cfg.Database.EncryptionPassword = "external-public-create-password-long"
		cfg.Database.EncryptionCredentialRefs = map[string]string{"public_tenant": "independent-public-tenant-password-long"}
		cfg.Database.AsyncWritesEnabled = false
		cfg.Memory.DecayEnabled, cfg.Memory.AutoLinksEnabled, cfg.Memory.EmbeddingEnabled = false, false, false
		return cfg
	}
	open := func() (*nornicdb.DB, *Server) {
		db, err := nornicdb.Open(root, settings())
		require.NoError(t, err)
		serverCfg := DefaultConfig()
		serverCfg.ProcessConfig, serverCfg.EmbeddingEnabled, serverCfg.MCPEnabled = settings(), false, false
		server, err := New(db, nil, serverCfg)
		require.NoError(t, err)
		return db, server
	}
	closeBoth := func(db *nornicdb.DB, server *Server) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, server.Stop(ctx))
		require.NoError(t, db.Close())
	}
	db, server := open()
	for _, tc := range []struct{ name, cipher, suite, layout string }{
		{"aes_public", "aes-256", "aes-256-gcm", "standard"},
		{"xchacha_public", "aes-256", "xchacha20-poly1305", "standard"},
		{"xchacha_live", "xchacha20-poly1305", "xchacha20-poly1305", "standard"},
		{"xchacha_experimental", "xchacha20-poly1305", "xchacha20-poly1305", "experimental"},
	} {
		statement := "CREATE DATABASE " + tc.name + " OPTIONS {storage: 'isolated', layout: '" + tc.layout + "', encryption: '" + tc.cipher + "', recoverySnapshotEncryptionSuite: '" + tc.suite + "'}"
		require.Empty(t, postStatement(t, server, "system", statement, "").Errors, statement)
		require.Empty(t, postStatement(t, server, tc.name, "CREATE (:Doc {value: 11})", "").Errors)
		info, err := server.dbManager.GetDatabase(tc.name)
		require.NoError(t, err)
		require.NotEmpty(t, info.IsolatedStoreID)
		_, err = os.Stat(filepath.Join(storage.PreparedDatabasesDirectory(root), info.IsolatedStoreID, "db.salt"))
		require.NoError(t, err)
	}
	credentialStatement := "CREATE DATABASE ref_public OPTIONS {storage: 'isolated', encryption: 'aes-256', encryptionCredentialRef: 'public_tenant'}"
	require.Empty(t, postStatement(t, server, "system", credentialStatement, "").Errors)
	require.Empty(t, postStatement(t, server, "ref_public", "CREATE (:Doc {value: 23})", "").Errors)
	for _, statement := range []string{
		"CREATE DATABASE bad_shared_encryption OPTIONS {storage: 'shared', encryption: 'plaintext'}",
		"CREATE DATABASE bad_shared_ref OPTIONS {storage: 'shared', encryption: 'aes-256', encryptionCredentialRef: 'public_tenant'}",
		"CREATE DATABASE bad_missing_ref OPTIONS {storage: 'isolated', encryption: 'aes-256', encryptionCredentialRef: 'missing'}",
		"CREATE DATABASE bad_secret_option OPTIONS {encryptionPassword: 'must-not-persist'}",
		"CREATE DATABASE bad_backup_suite OPTIONS {backupEncryptionSuite: 'xchacha20-poly1305'}",
	} {
		require.NotEmpty(t, postStatement(t, server, "system", statement, "").Errors, statement)
	}
	closeBoth(db, server)
	db, server = open()
	defer closeBoth(db, server)
	for _, tc := range []struct{ name, cipher, suite, layout string }{
		{"aes_public", "aes-256", "aes-256-gcm", "standard"},
		{"xchacha_public", "aes-256", "xchacha20-poly1305", "standard"},
		{"xchacha_live", "xchacha20-poly1305", "xchacha20-poly1305", "standard"},
		{"xchacha_experimental", "xchacha20-poly1305", "xchacha20-poly1305", "experimental"},
	} {
		result := postStatement(t, server, tc.name, "MATCH (n:Doc) RETURN count(n)", "")
		require.Empty(t, result.Errors)
		require.EqualValues(t, 1, result.Results[0].Data[0].Row[0])
		options, err := server.dbManager.DatabaseOptions(tc.name)
		require.NoError(t, err)
		require.Equal(t, tc.cipher, options[multidb.OptionEncryption])
		require.Equal(t, tc.suite, options[multidb.OptionRecoverySnapshotEncryptionSuite])
		require.Equal(t, tc.layout, options[multidb.OptionPhysicalLayout])
	}
	refResult := postStatement(t, server, "ref_public", "MATCH (n:Doc) RETURN n.value", "")
	require.Empty(t, refResult.Errors)
	require.EqualValues(t, 23, refResult.Results[0].Data[0].Row[0])
	refOptions, err := server.dbManager.DatabaseOptions("ref_public")
	require.NoError(t, err)
	require.Equal(t, "public_tenant", refOptions[multidb.OptionEncryptionCredentialRef])
}

func TestProjectedDatabaseOfflineBackupRestoreReopens(t *testing.T) {
	t.Run("existing format", func(t *testing.T) { checkProjectedDatabaseOfflineBackupRestore(t, nil) })
	t.Run("encrypted archive", func(t *testing.T) { checkProjectedDatabaseOfflineBackupRestore(t, bytes.Repeat([]byte{0x1e}, 32)) })
}

func checkProjectedDatabaseOfflineBackupRestore(t *testing.T, backupKey []byte) {
	root := t.TempDir()
	settings := func() *nornicdb.Config {
		cfg := nornicdb.DefaultConfig()
		cfg.Auth.Enabled = false
		cfg.Database.EncryptionMode = "plaintext"
		if len(backupKey) != 0 {
			cfg.Database.BackupEncryptionSuite = "xchacha20-poly1305"
			cfg.Database.BackupEncryptionKey = backupKey
		}
		cfg.Database.AsyncWritesEnabled = false
		cfg.Database.WALAutoCompactionEnabled = false
		cfg.Memory.DecayEnabled, cfg.Memory.AutoLinksEnabled, cfg.Memory.EmbeddingEnabled = false, false, false
		return cfg
	}
	open := func(path string) (*nornicdb.DB, *Server) {
		db, err := nornicdb.Open(path, settings())
		require.NoError(t, err)
		serverCfg := DefaultConfig()
		serverCfg.ProcessConfig, serverCfg.EmbeddingEnabled, serverCfg.MCPEnabled = settings(), false, false
		server, err := New(db, nil, serverCfg)
		require.NoError(t, err)
		return db, server
	}
	closeBoth := func(db *nornicdb.DB, server *Server) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, server.Stop(ctx))
		require.NoError(t, db.Close())
	}
	db, server := open(root)
	require.Empty(t, postStatement(t, server, "system", "CREATE DATABASE projected_docs OPTIONS {projected: true, encryption: 'plaintext'}", "").Errors)
	require.Empty(t, postStatement(t, server, "projected_docs", "CREATE (:Doc {value: 7})", "").Errors)
	backup := filepath.Join(t.TempDir(), "all.native")
	response := makeRequest(t, server, http.MethodPost, "/admin/backup", map[string]string{"path": backup}, "")
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	closeBoth(db, server)
	restored := filepath.Join(t.TempDir(), "restored")
	if len(backupKey) != 0 {
		wrong := bytes.Repeat([]byte{0x2f}, 32)
		require.Error(t, multidb.RestoreDatabaseBackupWithKeys(t.Context(), backup, restored, wrong, nil))
		require.NoDirExists(t, restored)
	}
	require.NoError(t, multidb.RestoreDatabaseBackupWithStoreKeys(t.Context(), backup, restored, backupKey, nil,
		func(_ string, options map[string]string) ([]byte, error) {
			require.Equal(t, multidb.EncryptionPlaintext, options[multidb.OptionEncryption])
			return nil, nil
		}))
	db, server = open(restored)
	defer closeBoth(db, server)
	options, err := server.dbManager.DatabaseOptions("projected_docs")
	require.NoError(t, err)
	require.Equal(t, "true", options[multidb.OptionProjected])
	result := postStatement(t, server, "projected_docs", "MATCH (n:Doc) RETURN n.value", "")
	require.Empty(t, result.Errors)
	require.Len(t, result.Results[0].Data, 1)
	require.EqualValues(t, 7, result.Results[0].Data[0].Row[0])
}

func checkIsolatedStoreRecovery(t *testing.T, missingManifest, encrypted, experimental, projected bool, liveCipher string) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "true")
	root := t.TempDir()
	settings := func() *nornicdb.Config {
		cfg := nornicdb.DefaultConfig()
		cfg.Auth.Enabled = false
		cfg.Database.AsyncWritesEnabled = false
		cfg.Database.WALAutoCompactionEnabled = false
		cfg.Memory.DecayEnabled, cfg.Memory.AutoLinksEnabled, cfg.Memory.EmbeddingEnabled = false, false, false
		if encrypted {
			cfg.Database.EncryptionPassword = "synthetic recovery test password"
		} else {
			cfg.Database.EncryptionMode = "plaintext"
		}
		return cfg
	}
	open := func() (*Server, func()) {
		cfg := settings()
		db, err := nornicdb.Open(root, cfg)
		require.NoError(t, err)
		serverCfg := DefaultConfig()
		serverCfg.ProcessConfig, serverCfg.EmbeddingEnabled, serverCfg.MCPEnabled = cfg, false, false
		server, err := New(db, nil, serverCfg)
		if err != nil {
			_ = db.Close()
			require.NoError(t, err)
		}
		closed := false
		closeDB := func() {
			if !closed {
				closed = true
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				require.NoError(t, server.Stop(ctx))
				require.NoError(t, db.Close())
			}
		}
		t.Cleanup(closeDB)
		return server, closeDB
	}
	server, closeDB := open()
	key, err := nornicdb.ReadStorageEncryptionKey(root, settings())
	require.NoError(t, err)
	cipher := liveCipher
	if !encrypted {
		cipher = "plaintext"
	}
	createOptions := []string{"encryption: '" + cipher + "'"}
	if experimental {
		createOptions = append(createOptions, "layout: 'experimental'")
	}
	if projected {
		createOptions = append(createOptions, "projected: true")
	}
	createDatabase := "CREATE DATABASE recoverable OPTIONS {" + strings.Join(createOptions, ", ") + "}"
	recoveryNode := "CREATE (:Recovery {value: 1})"
	recoveryPayload := ""
	if experimental || projected {
		recoveryPayload = strings.Repeat("recovery payload ", 64)
		recoveryNode = "CREATE (:Recovery {value: 1, payload: '" + recoveryPayload + "'})"
	}
	for db, statement := range map[string]string{
		"system": createDatabase,
		"nornic": "CREATE (:Healthy {value: 1})",
	} {
		require.Empty(t, postStatement(t, server, db, statement, "").Errors)
	}
	require.Empty(t, postStatement(t, server, "recoverable", recoveryNode, "").Errors)
	if experimental {
		options, err := server.dbManager.DatabaseOptions("recoverable")
		require.NoError(t, err)
		require.Equal(t, multidb.LayoutExperimental, options[multidb.OptionPhysicalLayout])
	}
	info, err := server.dbManager.GetDatabase("recoverable")
	require.NoError(t, err)
	dir, err := storage.PreparedDatabaseDirectory(root, info.IsolatedStoreID)
	require.NoError(t, err)
	isolatedCfg := settings()
	if encrypted {
		isolatedCfg.Database.EncryptionSuite = liveCipher
	}
	isolatedKey, err := nornicdb.ReadStorageEncryptionKey(dir, isolatedCfg)
	require.NoError(t, err)

	nodes := filepath.Join(t.TempDir(), "nodes.csv")
	require.NoError(t, os.WriteFile(nodes, []byte(":ID\nseed\n"), 0600))
	id, _, err := adminimport.StageFullWithKey(t.Context(), root, adminimport.Options{
		DatabaseName: "seeded", NodeSources: []string{"Seed=" + nodes},
	}, key)
	require.NoError(t, err)
	require.NoError(t, server.dbManager.PublishPreparedDatabase(t.Context(), "seeded", id, nil, func(context.Context, []string) error { return nil }))
	require.Empty(t, postStatement(t, server, "seeded", "CREATE (:Seed {value: 2})", "").Errors)
	seededDir, err := storage.PreparedDatabaseDirectory(root, id)
	require.NoError(t, err)
	closeDB()
	// This is the unrecoverable control store: keep its node data but remove
	// recovery artifacts so a corrupt manifest cannot be repaired.
	require.NoError(t, os.RemoveAll(filepath.Join(seededDir, "wal")))
	require.NoError(t, os.RemoveAll(filepath.Join(seededDir, "snapshots")))
	require.NoDirExists(t, filepath.Join(seededDir, "wal"))
	require.NoDirExists(t, filepath.Join(seededDir, "snapshots"))

	// Capture the first node, then append a durable WAL record after that snapshot.
	walDir := filepath.Join(dir, "wal")
	wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, EncryptionKey: isolatedKey})
	require.NoError(t, err)
	native, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(
		storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: dir, EncryptionKey: isolatedKey, EncryptionSuite: liveCipher, ExperimentalLayout: experimental, Projected: projected}),
	)
	require.NoError(t, err)
	snapshots := filepath.Join(dir, "snapshots")
	require.NoError(t, os.MkdirAll(snapshots, 0700))
	snapshotSuite := ""
	if liveCipher == "xchacha20-poly1305" {
		snapshotSuite = "xchacha20-poly1305"
	}
	require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), native, filepath.Join(snapshots, "snapshot-00000000000000000001.json"), storage.SnapshotOptions{Sequence: wal.Sequence(), EncryptionKey: isolatedKey, EncryptionSuite: snapshotSuite}))
	require.NoError(t, native.Close())
	require.NoError(t, wal.AppendWithDatabase(storage.OpCreateNode, storage.WALNodeData{
		Node: &storage.Node{ID: "after-snapshot", Labels: []string{"Recovery"}, Properties: map[string]any{"payload": recoveryPayload}},
	}, "recoverable"))
	require.NoError(t, wal.Close())
	damage := []byte("corrupted native manifest")
	manifest := filepath.Join(dir, "MANIFEST")
	if missingManifest {
		require.NoError(t, os.Remove(manifest))
	} else {
		require.NoError(t, os.WriteFile(manifest, damage, 0600))
	}
	require.NoError(t, os.WriteFile(filepath.Join(seededDir, "MANIFEST"), damage, 0600))

	server, closeDB = open()
	checkCount := func(database, statement string, want int) {
		result := postStatement(t, server, database, statement, "")
		require.Empty(t, result.Errors)
		require.EqualValues(t, want, result.Results[0].Data[0].Row[0])
	}
	checkCount("nornic", "MATCH (n:Healthy) RETURN count(n)", 1)
	checkCount("recoverable", "MATCH (n:Recovery) RETURN count(n)", 2)
	if experimental || projected {
		checkCount("recoverable", "MATCH (n:Recovery {payload: '"+recoveryPayload+"'}) RETURN count(n)", 2)
	}
	if experimental {
		options, err := server.dbManager.DatabaseOptions("recoverable")
		require.NoError(t, err)
		require.Equal(t, multidb.LayoutExperimental, options[multidb.OptionPhysicalLayout])
	}
	failed, err := server.dbManager.GetDatabase("seeded")
	require.NoError(t, err)
	require.Equal(t, "offline", failed.Status)
	_, err = server.dbManager.GetStorage("seeded")
	require.ErrorIs(t, err, multidb.ErrDatabaseOffline)
	require.ErrorIs(t, server.dbManager.SetDatabaseStatus(t.Context(), "seeded", "online"), multidb.ErrDatabaseOffline)
	unchanged, err := os.ReadFile(filepath.Join(seededDir, "MANIFEST"))
	require.NoError(t, err)
	require.Equal(t, damage, unchanged)
	preserved, err := filepath.Glob(dir + ".corrupted-*")
	require.NoError(t, err)
	require.Len(t, preserved, 1)
	_, _, err = storage.ReadPreparedDatabase(root, info.IsolatedStoreID, "recoverable")
	require.NoError(t, err)
	if encrypted {
		require.Error(t, storage.VerifyBadgerEncryptionKey(dir, nil))
		require.NoError(t, storage.VerifyBadgerEncryptionKey(dir, isolatedKey))
		storedCipher, err := storage.ReadBadgerEncryptionSuite(dir, isolatedKey)
		require.NoError(t, err)
		require.Equal(t, liveCipher, storedCipher)
	}
	closeDB()
	server, _ = open()
	checkCount("recoverable", "MATCH (n:Recovery) RETURN count(n)", 2)
	if experimental {
		checkCount("recoverable", "MATCH (n:Recovery {payload: '"+recoveryPayload+"'}) RETURN count(n)", 2)
	}
}
