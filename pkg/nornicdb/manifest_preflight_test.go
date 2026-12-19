package nornicdb

import (
	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"testing"
)

func TestRootRecoveryBeforeBadgerCleanup(t *testing.T) {
	for _, damage := range []string{"missing", "table", "cut", "indexed", "disabled", "incomplete", "artifacts-only", "retired-tail"} {
		t.Run(damage, func(t *testing.T) {
			t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
			dir := t.TempDir()
			cfg := DefaultConfig()
			cfg.Database.EncryptionEnabled = false
			cfg.Memory.EmbeddingEnabled = false
			cfg.Memory.AutoLinksEnabled = false
			cfg.Database.WALAutoCompactionEnabled = false
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			node, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "one"})
			require.NoError(t, err)
			_, err = db.ExecuteCypher(t.Context(), "CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE", nil)
			require.NoError(t, err)
			w := db.GetBaseStorageForManager().(*storage.WALEngine)
			require.NoError(t, w.CreateRecoveryBaseline(t.Context(), filepath.Join(dir, "snapshots")))
			_, err = db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "two"})
			require.NoError(t, err)
			ns := db.defaultDatabaseName()
			require.NoError(t, db.Close())
			tables, err := filepath.Glob(filepath.Join(dir, "*.sst"))
			require.NoError(t, err)
			require.NotEmpty(t, tables)
			path := filepath.Join(dir, "MANIFEST")
			switch damage {
			case "indexed":
				raw, err := fixtureowner.OwnResult[*badger.DB](t, badger.ErrDBClosed)(badger.Open(badger.DefaultOptions(dir).WithLogger(nil)))
				require.NoError(t, err)
				require.NoError(t, raw.Update(func(tx *badger.Txn) error {
					k := append([]byte{1}, ns+":"+string(node.ID)...)
					if _, err := tx.Get(k); err != nil {
						return err
					}
					return tx.Set(k, nil)
				}))
				require.NoError(t, raw.Close())
			case "table":
				require.NoError(t, os.Remove(tables[0]))
			case "cut":
				info, err := os.Stat(path)
				require.NoError(t, err)
				require.NoError(t, os.Truncate(path, info.Size()-3))
			default:
				require.NoError(t, os.Remove(path))
			}
			if damage == "artifacts-only" || damage == "retired-tail" {
				entries, err := os.ReadDir(dir)
				require.NoError(t, err)
				for _, entry := range entries {
					if entry.Name() == "wal" || (entry.Name() == "snapshots" && damage == "artifacts-only") {
						continue
					}
					require.NoError(t, os.RemoveAll(filepath.Join(dir, entry.Name())))
				}
				tables = nil
			}
			if damage == "disabled" || damage == "incomplete" || damage == "retired-tail" {
				if damage == "disabled" {
					t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "false")
				} else {
					require.NoError(t, os.RemoveAll(filepath.Join(dir, "snapshots")))
				}
				failed, err := Open(dir, cfg)
				if failed != nil {
					_ = failed.Close()
				}
				require.Error(t, err)
				require.NoFileExists(t, path)
				for _, table := range tables {
					require.FileExists(t, table)
				}
				return
			}
			recovered, err := Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = recovered.Close() })
			r, err := recovered.ExecuteCypher(t.Context(), "MATCH (n:Doc) RETURN n.id ORDER BY n.id", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"one"}, {"two"}}, r.Rows)
			_, err = recovered.ExecuteCypher(t.Context(), "CREATE (:Doc {id:'one'})", nil)
			require.Error(t, err)
		})
	}
}
