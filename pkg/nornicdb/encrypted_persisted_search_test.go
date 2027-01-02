package nornicdb

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEncryptedPersistedSearch(t *testing.T) {
	for _, encrypted := range []bool{true, false} {
		mode := "encrypted"
		if !encrypted {
			mode = "plaintext"
		}
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cfg := testEncryptionConfig("search-persist-password-12345")
			if !encrypted {
				cfg.Database.EncryptionEnabled = false
				cfg.Database.EncryptionMode = "plaintext"
				cfg.Database.EncryptionPassword = ""
			}
			cfg.Database.PersistSearchIndexes = true
			cfg.Memory.EmbeddingEnabled = false
			const apiValue = "searchapimarkerxyz"
			const cypherValue = "searchcyphermarkerxyz"
			for i := 0; i < 2; i++ {
				db, err := Open(dir, cfg)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				if i == 0 {
					_, err = db.CreateNode(t.Context(), []string{"Note"}, map[string]any{"text": apiValue})
					require.NoError(t, err)
					_, err = db.ExecuteCypher(t.Context(), "CREATE (:Note {text: $s})", map[string]any{"s": cypherValue})
					require.NoError(t, err)
				}
				for _, value := range []string{apiValue, cypherValue} {
					require.Eventually(t, func() bool {
						hits, err := db.Search(t.Context(), value, nil, 5)
						return err == nil && len(hits) > 0
					}, 20*time.Second, 50*time.Millisecond)
				}
				require.NoError(t, db.Close())
				var exposed []string
				var haveBM25 bool
				require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
					if err != nil || d.IsDir() {
						return err
					}
					if !strings.Contains(path, string(filepath.Separator)+"search"+string(filepath.Separator)) {
						return nil
					}
					if d.Name() == "bm25.v2" {
						haveBM25 = true
						protected, err := storage.IsEncryptedSnapshot(path)
						require.NoError(t, err)
						require.Equal(t, encrypted, protected)
					}
					data, err := os.ReadFile(path)
					if err != nil {
						return err
					}
					if bytes.Contains(data, []byte(apiValue)) || bytes.Contains(data, []byte(cypherValue)) {
						exposed = append(exposed, filepath.Base(path))
					}
					return nil
				}))
				require.True(t, haveBM25)
				if encrypted {
					require.Empty(t, exposed)
				} else {
					require.Contains(t, exposed, "bm25.v2")
				}
			}
		})
	}
}

// A wrong key is an error of the store. It never gets as far as the saved
// search files, which would otherwise look damaged and be built again.
func TestWrongKeyLeavesSavedSearchFiles(t *testing.T) {
	dir := t.TempDir()
	open := func(password string) (*DB, error) {
		cfg := testEncryptionConfig(password)
		cfg.Database.PersistSearchIndexes = true
		cfg.Memory.EmbeddingEnabled = false
		db, err := Open(dir, cfg)
		if err == nil {
			t.Cleanup(func() { _ = db.Close() })
		}
		return db, err
	}
	found := func(db *DB) {
		t.Helper()
		require.Eventually(t, func() bool {
			hits, err := db.Search(t.Context(), "wrongkeymarker", nil, 5)
			return err == nil && len(hits) == 1
		}, 20*time.Second, 50*time.Millisecond)
	}
	saved := func() map[string]string {
		files := map[string]string{}
		require.NoError(t, filepath.WalkDir(filepath.Join(dir, "search"), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			data, err := os.ReadFile(path)
			files[path] = string(data)
			return err
		}))
		return files
	}
	db, err := open("search-persist-password-12345")
	require.NoError(t, err)
	_, err = db.CreateNode(t.Context(), []string{"Note"}, map[string]any{"text": "wrongkeymarker"})
	require.NoError(t, err)
	found(db)
	require.NoError(t, db.Close())
	before := saved()
	require.NotEmpty(t, before)

	_, err = open("another-password-1234567890")
	require.Error(t, err)
	require.Equal(t, before, saved())

	db, err = open("search-persist-password-12345")
	require.NoError(t, err)
	found(db)
	require.NoError(t, db.Close())
}

func TestEncryptedSearchIsolatedUpgrade(t *testing.T) {
	root := t.TempDir()
	cfg := plaintextTestConfig()
	cfg.Database.EncryptionCredentialRefs = map[string]string{"vault": "external-tenant-password-with-entropy-0001"}
	cfg.DeferSearchWarmup = true
	cfg.Database.PersistSearchIndexes = true
	cfg.Database.AsyncWritesEnabled = false
	cfg.Memory.EmbeddingEnabled = false
	db, err := Open(root, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	mc := multidb.DefaultConfig()
	mc.IsolatedStores = db.IsolatedStoreConfig()
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
	db.SetDatabaseStorageResolver(manager.GetStorage)
	require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{
		Name: "vault", Options: map[string]string{
			multidb.OptionStorageLayout:           multidb.StorageIsolated,
			multidb.OptionEncryption:              multidb.EncryptionXChaCha20Poly1305,
			multidb.OptionEncryptionProvider:      "password",
			multidb.OptionEncryptionCredentialRef: "vault",
		},
	}))
	store, err := manager.GetStorage("vault")
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{ID: "vault:doc", Labels: []string{"Doc"}, Properties: map[string]any{"text": "isolatedsecretmarker"}})
	require.NoError(t, err)
	svc, err := db.EnsureSearchIndexes(t.Context(), "vault", store, SearchIndexBuildWait)
	require.NoError(t, err)
	require.Equal(t, 1, svc.FulltextDocCount())
	require.NoError(t, db.Close())
	vaultDir := filepath.Join(root, "search", "vault")
	current, err := readSearchStateToken(filepath.Join(vaultDir, searchStateCurrentFile))
	require.NoError(t, err)
	currentBM25 := filepath.Join(vaultDir, current, "bm25.v2")
	encrypted, err := storage.IsEncryptedSnapshot(currentBM25)
	require.NoError(t, err)
	require.True(t, encrypted)
	// A dormant isolated database on a plaintext installation must retire
	// plaintext files even if persistence is disabled on the next startup.
	old := filepath.Join(vaultDir, "g-1234567890abcdef")
	ordinary := filepath.Join(root, "search", "ordinary", "bm25.v2")
	legacy := []string{
		filepath.Join(vaultDir, "bm25"),
		filepath.Join(old, "bm25.v2"),
		filepath.Join(old, ".search-population-123", "bm25.v2.previous"),
		filepath.Join(old, "bm25.v2.tmp"),
		filepath.Join(old, "vectors.meta"),
		filepath.Join(old, "vectors.vec"),
		filepath.Join(old, "vectors.vec.codes"),
	}
	keep := []string{ordinary, filepath.Join(old, "unrelated")}
	for _, path := range append(legacy, keep...) {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
		require.NoError(t, os.WriteFile(path, []byte("legacy-secret-marker"), 0600))
	}
	cfg.Database.PersistSearchIndexes = false
	reopened, err := Open(root, cfg)
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
	for _, path := range legacy {
		require.NoFileExists(t, path)
	}
	for _, path := range append(keep, currentBM25) {
		require.FileExists(t, path)
	}
}
