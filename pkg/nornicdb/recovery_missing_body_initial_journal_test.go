package nornicdb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func n152PreservedDirs(t *testing.T, dir string) []string {
	t.Helper()
	matches, err := filepath.Glob(dir + ".corrupted-*")
	require.NoError(t, err)
	return matches
}

func n152CorruptNodeBody(t *testing.T, dir string, nodeKey []byte) {
	t.Helper()
	raw, err := fixtureowner.OwnResult[*badger.DB](t, badger.ErrDBClosed)(badger.Open(badger.DefaultOptions(dir).WithLogger(nil)))
	require.NoError(t, err)
	require.NoError(t, raw.Update(func(tx *badger.Txn) error {
		if _, err := tx.Get(nodeKey); err != nil {
			return err
		}
		return tx.Set(nodeKey, nil)
	}))
	require.NoError(t, raw.Close())
}

func TestN152MissingLiveBodyRecoversFromCompleteSnapshotJournal(t *testing.T) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	dir := t.TempDir()
	cfg := schemaRecoveryDurabilityConfig()
	cfg.Database.EncryptionPassword = ""
	cfg.Database.EncryptionMode = "plaintext"
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	_, err = db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "one"})
	require.NoError(t, err)
	w := db.GetBaseStorageForManager().(*storage.WALEngine)
	require.NoError(t, w.CreateRecoveryBaseline(t.Context(), filepath.Join(dir, "snapshots")))
	two, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "two"})
	require.NoError(t, err)
	nodeKey := append([]byte{1}, db.defaultDatabaseName()+":"+string(two.ID)...)
	require.NoError(t, db.Close())

	raw, err := fixtureowner.OwnResult[*badger.DB](t, badger.ErrDBClosed)(badger.Open(badger.DefaultOptions(dir).WithLogger(nil)))
	require.NoError(t, err)
	require.NoError(t, raw.Update(func(tx *badger.Txn) error {
		if _, err := tx.Get(nodeKey); err != nil {
			return err
		}
		return tx.Delete(nodeKey)
	}))
	require.NoError(t, raw.Close())

	reopened, err := Open(dir, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	result, err := reopened.ExecuteCypher(t.Context(), "MATCH (n:Doc) RETURN n.id ORDER BY n.id", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"one"}, {"two"}}, result.Rows)

	preserved := n152PreservedDirs(t, dir)
	require.Len(t, preserved, 1)
	manifestBytes, err := os.ReadFile(filepath.Join(preserved[0], "recovery-manifest.json"))
	require.NoError(t, err)
	var manifest RecoveryStatus
	require.NoError(t, json.Unmarshal(manifestBytes, &manifest))
	require.Equal(t, RecoveryPhaseComplete, manifest.Phase)
}

func TestN152MissingLiveBodyRespectsDisabledAutoRecovery(t *testing.T) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "false")
	dir := t.TempDir()
	cfg := schemaRecoveryDurabilityConfig()
	cfg.Database.EncryptionPassword = ""
	cfg.Database.EncryptionMode = "plaintext"
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	_, err = db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "one"})
	require.NoError(t, err)
	w := db.GetBaseStorageForManager().(*storage.WALEngine)
	require.NoError(t, w.CreateRecoveryBaseline(t.Context(), filepath.Join(dir, "snapshots")))
	two, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "two"})
	require.NoError(t, err)
	nodeKey := append([]byte{1}, db.defaultDatabaseName()+":"+string(two.ID)...)
	require.NoError(t, db.Close())

	raw, err := fixtureowner.OwnResult[*badger.DB](t, badger.ErrDBClosed)(badger.Open(badger.DefaultOptions(dir).WithLogger(nil)))
	require.NoError(t, err)
	require.NoError(t, raw.Update(func(tx *badger.Txn) error {
		return tx.Delete(nodeKey)
	}))
	require.NoError(t, raw.Close())

	reopened, err := Open(dir, cfg)
	if reopened != nil {
		_ = reopened.Close()
	}
	require.ErrorContains(t, err, "live entity missing its stored body")
	require.Empty(t, n152PreservedDirs(t, dir))
}

func TestN152CompleteInitialJournalAdmitsSchemaWithoutSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name         string
		removeNative bool
		disableAuto  bool
	}{
		{name: "bootstrap without native files", removeNative: true, disableAuto: true},
		{name: "guarded recovery keeps native files", removeNative: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.disableAuto {
				t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "false")
			} else {
				t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
			}
			dir := t.TempDir()
			cfg := schemaRecoveryDurabilityConfig()
			cfg.Database.EncryptionPassword = ""
			cfg.Database.EncryptionMode = "plaintext"
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			_, err = db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "one"})
			require.NoError(t, err)
			_, err = db.ExecuteCypher(t.Context(), "CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE", nil)
			require.NoError(t, err)
			_, err = db.ExecuteCypher(t.Context(), "CREATE (:Doc {id:'two'})", nil)
			require.NoError(t, err)
			require.NoError(t, db.Close())
			require.NoError(t, os.Remove(filepath.Join(dir, "MANIFEST")))
			if tc.removeNative {
				entries, err := os.ReadDir(dir)
				require.NoError(t, err)
				for _, entry := range entries {
					if entry.Name() == "wal" {
						continue
					}
					require.NoError(t, os.RemoveAll(filepath.Join(dir, entry.Name())))
				}
			}

			reopened, err := Open(dir, cfg)
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			result, err := reopened.ExecuteCypher(t.Context(), "MATCH (n:Doc) RETURN n.id ORDER BY n.id", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"one"}, {"two"}}, result.Rows)
			_, err = reopened.ExecuteCypher(t.Context(), "CREATE (:Doc {id:'one'})", nil)
			require.ErrorContains(t, err, "UNIQUE")
			entries, err := filepath.Glob(filepath.Join(dir, "snapshots", "snapshot-*.json"))
			require.NoError(t, err)
			require.NotEmpty(t, entries, "reopened store publishes a schema-capable baseline")
		})
	}
}

func TestN152CorruptBodyBaselineFailurePreservesDiagnosisAndRecovers(t *testing.T) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	dir := t.TempDir()
	cfg := schemaRecoveryDurabilityConfig()
	cfg.Database.EncryptionPassword = ""
	cfg.Database.EncryptionMode = "plaintext"
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	node, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "one"})
	require.NoError(t, err)
	_, err = db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "two"})
	require.NoError(t, err)
	nodeKey := append([]byte{1}, db.defaultDatabaseName()+":"+string(node.ID)...)
	require.NoError(t, db.Close())
	n152CorruptNodeBody(t, dir, nodeKey)

	first, err := Open(dir, cfg)
	if first != nil {
		_ = first.Close()
	}
	require.ErrorContains(t, err, "node body empty")
	require.ErrorContains(t, err, "verified backup")
	require.ErrorContains(t, err, "schema")
	require.Empty(t, n152PreservedDirs(t, dir), "failed baseline publication must preserve the original store in place")
	require.FileExists(t, filepath.Join(dir, "MANIFEST"))

	second, err := Open(dir, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, second.Close()) }()
	result, err := second.ExecuteCypher(t.Context(), "MATCH (n:Doc) RETURN n.id ORDER BY n.id", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"one"}, {"two"}}, result.Rows)
	require.Len(t, n152PreservedDirs(t, dir), 1)
}

func TestN152CorruptBodyBaselineFailureKeepsDiagnosisWithOldSnapshot(t *testing.T) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	dir := t.TempDir()
	cfg := schemaRecoveryDurabilityConfig()
	cfg.Database.EncryptionPassword = ""
	cfg.Database.EncryptionMode = "plaintext"
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	node, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "one"})
	require.NoError(t, err)
	_, err = db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "two"})
	require.NoError(t, err)
	nodeKey := append([]byte{1}, db.defaultDatabaseName()+":"+string(node.ID)...)
	require.NoError(t, db.Close())
	n152CorruptNodeBody(t, dir, nodeKey)

	first, err := Open(dir, cfg)
	if first != nil {
		_ = first.Close()
	}
	require.ErrorContains(t, err, "node body empty")
	legacyPath := filepath.Join(dir, "snapshots", "snapshot-legacy.json")
	require.NoError(t, os.WriteFile(legacyPath, []byte(`{"sequence":1,"nodes":[],"edges":[],"version":"1.0"}`), 0o600))

	second, err := Open(dir, cfg)
	if second != nil {
		_ = second.Close()
	}
	require.ErrorContains(t, err, "node body empty", "next start must keep the corrupt-body diagnosis")
	require.ErrorContains(t, err, "schema-capable recovery snapshot unavailable")
	require.Empty(t, n152PreservedDirs(t, dir), "an old snapshot must not be skipped for a WAL-only rebuild")
	require.FileExists(t, legacyPath)
}

func TestN152HistoricalTransactionOnlyJournalIsNotCompleteRecovery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		append func(*storage.WAL) error
	}{
		{
			name: "transaction markers only",
			append: func(wal *storage.WAL) error {
				if err := wal.Append(storage.OpTxBegin, storage.WALTxData{TxID: "tx-1"}); err != nil {
					return err
				}
				return wal.Append(storage.OpTxCommit, storage.WALTxData{TxID: "tx-1", OpCount: 1})
			},
		},
		{
			name: "historical operation records",
			append: func(wal *storage.WAL) error {
				if err := wal.Append(storage.OpTxBegin, storage.WALTxData{TxID: "tx-2"}); err != nil {
					return err
				}
				if err := wal.Append(storage.OpCreateNode, storage.WALNodeData{Node: &storage.Node{ID: "test:one", Labels: []string{"Doc"}}}); err != nil {
					return err
				}
				return wal.Append(storage.OpTxCommit, storage.WALTxData{TxID: "tx-2", OpCount: 1})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
			dir := t.TempDir()
			walDir := filepath.Join(dir, "wal")
			wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, SyncMode: "immediate"})
			require.NoError(t, err)
			require.NoError(t, tc.append(wal))
			require.NoError(t, wal.Close())

			cfg := schemaRecoveryDurabilityConfig()
			cfg.Database.EncryptionPassword = ""
			cfg.Database.EncryptionMode = "plaintext"
			db, err := Open(dir, cfg)
			if db != nil {
				_ = db.Close()
			}
			require.ErrorContains(t, err, "journal does not prove a complete initial population")
			require.Empty(t, n152PreservedDirs(t, dir))
			require.FileExists(t, filepath.Join(walDir, "wal.log"))
		})
	}
}
