package nornicdb

import (
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A damaged body with no derived indexes can pass native open. Compaction
// must keep its journal, and the next open must use a complete recovery cut.
func TestReopenAfterUnreadableSnapshotInput(t *testing.T) {
	for _, baseline := range []bool{true, false} {
		t.Run(map[bool]string{true: "recover", false: "no-cut"}[baseline], func(t *testing.T) {
			t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
			dir := t.TempDir()
			cfg := plaintextTestConfig()
			cfg.Database.WALAutoCompactionEnabled = false
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			node, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "one"})
			require.NoError(t, err)
			snaps := filepath.Join(dir, "snapshots")
			if baseline {
				w := db.GetBaseStorageForManager().(*storage.WALEngine)
				require.NoError(t, w.CreateRecoveryBaseline(t.Context(), snaps))
			}
			_, err = db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"id": "two"})
			require.NoError(t, err)
			key := append([]byte{1}, db.defaultDatabaseName()+":"+string(node.ID)...)
			require.NoError(t, db.Close())
			raw, err := fixtureowner.OwnResult[*badger.DB](t, badger.ErrDBClosed)(badger.Open(badger.DefaultOptions(dir).WithLogger(nil)))
			require.NoError(t, err)
			require.NoError(t, raw.Update(func(tx *badger.Txn) error {
				if _, err := tx.Get(key); err != nil {
					return err
				}
				return tx.Set(key, nil)
			}))
			require.NoError(t, raw.Close())
			if !baseline {
				failed, err := Open(dir, cfg)
				if failed != nil {
					_ = failed.Close()
				}
				require.ErrorContains(t, err, "node body empty")
				require.ErrorContains(t, err, "verified backup")
				require.ErrorContains(t, err, "schema")
				require.FileExists(t, filepath.Join(dir, "MANIFEST"))
				require.NoFileExists(t, historicalRecoveryBaselinePath(dir))
				return
			}
			running, err := Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = running.Close() })
			w := running.GetBaseStorageForManager().(*storage.WALEngine)
			require.ErrorContains(t, w.CreateRecoveryBaseline(t.Context(), snaps), "node body empty")
			require.NoError(t, running.Close())
			rebuilt, err := Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = rebuilt.Close() })
			require.NoError(t, rebuilt.GetBaseStorageForManager().(*storage.WALEngine).CreateRecoveryBaseline(t.Context(), snaps))
			r, err := rebuilt.ExecuteCypher(t.Context(), "MATCH (n:Doc) RETURN n.id ORDER BY n.id", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"one"}, {"two"}}, r.Rows)
		})
	}
}
