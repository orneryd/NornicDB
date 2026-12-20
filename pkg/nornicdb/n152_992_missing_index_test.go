package nornicdb

import (
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Model the surviving records of an interrupted shutdown without filling a disk.
func TestReopenIncompleteNodeIndexes(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		dictionary, baseline bool
	}{
		{"label", false, false}, {"legacy-clean", false, false}, {"dictionary", true, true}, {"no-cut", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
			dir := t.TempDir()
			cfg := plaintextTestConfig()
			cfg.Database.WALAutoCompactionEnabled = false
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			_, err = db.ExecuteCypher(t.Context(), "CREATE (:FillClose {i:1})-[:NEXT]->(:FillClose {i:2})", nil)
			require.NoError(t, err)
			if tc.baseline {
				require.NoError(t, db.GetBaseStorageForManager().(*storage.WALEngine).CreateRecoveryBaseline(t.Context(), filepath.Join(dir, "snapshots")))
			}
			require.NoError(t, db.Close())
			raw, err := fixtureowner.OwnResult[*badger.DB](t, badger.ErrDBClosed)(badger.Open(badger.DefaultOptions(dir).WithLogger(nil)))
			require.NoError(t, err)
			require.NoError(t, raw.Update(func(tx *badger.Txn) error {
				marker := []byte{0x10, 0x08}
				if tc.name == "legacy-clean" {
					if err := tx.Set(marker, []byte{1}); err != nil {
						return err
					}
				} else if err := tx.Delete(marker); err != nil {
					return err
				}
				prefix := append([]byte{0x03}, "FillClose\x00"...)
				if tc.dictionary {
					prefix = []byte{0x1a}
				}
				it := tx.NewIterator(badger.DefaultIteratorOptions)
				defer it.Close()
				found := 0
				for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
					if tc.dictionary {
						num, err := it.Item().ValueCopy(nil)
						if err != nil {
							return err
						}
						if err := tx.Delete(append([]byte{0x1d}, num...)); err != nil {
							return err
						}
					}
					if err := tx.Delete(it.Item().KeyCopy(nil)); err != nil {
						return err
					}
					found++
					if !tc.dictionary {
						break
					}
				}
				if tc.dictionary {
					require.Equal(t, 2, found)
				} else {
					require.Equal(t, 1, found)
				}
				return nil
			}))
			require.NoError(t, raw.Close())
			reopened, err := Open(dir, cfg)
			if reopened != nil {
				t.Cleanup(func() { _ = reopened.Close() })
			}
			if tc.dictionary && !tc.baseline {
				require.ErrorContains(t, err, "schema recovery")
				require.FileExists(t, filepath.Join(dir, "MANIFEST"))
				return
			}
			require.NoError(t, err)
			rows, err := reopened.ExecuteCypher(t.Context(), "MATCH (n:FillClose) WHERE n.i > 0 RETURN n.i ORDER BY n.i", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}, {int64(2)}}, rows.Rows)
			rows, err = reopened.ExecuteCypher(t.Context(), "MATCH (a:FillClose)-[:NEXT]->(b:FillClose) RETURN a.i,b.i", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1), int64(2)}}, rows.Rows)
			require.NoError(t, reopened.Close())
			again, err := Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = again.Close() })
			rows, err = again.ExecuteCypher(t.Context(), "MATCH (a:FillClose)-[:NEXT]->(b:FillClose) RETURN a.i,b.i", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1), int64(2)}}, rows.Rows)
		})
	}
}
