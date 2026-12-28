package nornicdb

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// recoverySnapshots lists the snapshots of one store.
func recoverySnapshots(t *testing.T, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "snapshots", "snapshot-*.json"))
	require.NoError(t, err)
	return paths
}

// A store is copied again only after enough changes. Until then the last
// snapshot and the journal must rebuild a damaged store with every
// acknowledged write, in each kind of store automatic compaction runs in.
func TestDamagedStoreKeepsChangesSinceAnOldSnapshot(t *testing.T) {
	for name, configure := range map[string]func(*Config){
		"plaintext":    func(c *Config) { c.Database.EncryptionMode = "plaintext" },
		"encrypted":    func(c *Config) { c.Database.EncryptionPassword = externalTestPassword },
		"write-behind": func(c *Config) { c.Database.EncryptionMode = "plaintext"; c.Database.AsyncWritesEnabled = true },
	} {
		for _, isolated := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/isolated=%t", name, isolated), func(t *testing.T) {
				t.Parallel()
				cfg := DefaultConfig()
				cfg.Database.AsyncWritesEnabled = false
				configure(cfg)
				cfg.Memory.EmbeddingEnabled = false
				cfg.Memory.DecayEnabled = false
				cfg.Memory.AutoLinksEnabled = false
				cfg.Database.WALSnapshotInterval = 10 * time.Millisecond
				root := t.TempDir()
				database, dir := "nornic", root
				open := func() (*DB, storage.Engine) {
					db, err := Open(root, cfg)
					require.NoError(t, err)
					mc := multidb.DefaultConfig()
					mc.IsolatedStores = db.IsolatedStoreConfig()
					manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), mc)
					require.NoError(t, err)
					db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
					if isolated {
						database = "tenant"
						if !manager.Exists(database) {
							require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: database, Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated}}))
						}
						info, err := manager.GetDatabase(database)
						require.NoError(t, err)
						dir = filepath.Join(storage.PreparedDatabasesDirectory(root), info.IsolatedStoreID)
					}
					store, err := manager.GetStorage(database)
					require.NoError(t, err)
					return db, store
				}
				db, store := open()
				const nodes = 200
				at := func(i int) storage.NodeID { return storage.NodeID(fmt.Sprintf("doc-%d", i)) }
				for i := range nodes {
					_, err := store.CreateNode(t.Context(), &storage.Node{ID: at(i), Labels: []string{"Doc"}, Properties: map[string]any{"rev": int64(0)}})
					require.NoError(t, err)
				}
				require.Eventually(t, func() bool { return len(recoverySnapshots(t, dir)) > 0 }, 20*time.Second, 5*time.Millisecond)
				first := recoverySnapshots(t, dir)
				for rev := int64(1); rev <= 3; rev++ {
					for i := range nodes {
						require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: at(i), Labels: []string{"Doc"}, Properties: map[string]any{"rev": rev}}}))
					}
					time.Sleep(5 * cfg.Database.WALSnapshotInterval)
				}
				require.Equal(t, first, recoverySnapshots(t, dir), "small changes led to a complete copy of the store")
				require.NoError(t, db.Close())

				require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("damaged"), 0o600))
				db, store = open()
				defer func() { require.NoError(t, db.Close()) }()
				preserved, err := filepath.Glob(dir + ".corrupted-*")
				require.NoError(t, err)
				require.Len(t, preserved, 1, "the damaged store was rebuilt")
				for i := range nodes {
					node, err := store.GetNode(t.Context(), at(i))
					require.NoError(t, err)
					require.EqualValues(t, 3, node.Properties["rev"], "an acknowledged write is lost")
				}
			})
		}
	}
}

// After a native restore the older snapshots belong to the replaced store. The
// restored one gets its own at the next check, without another write, also if
// nothing had been written before the restore. It gets another one if that file
// is lost, though older ones are still there.
func TestRestoredStoreIsRecoverableAtOnce(t *testing.T) {
	cfg := plaintextTestConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Database.WALSnapshotInterval = 10 * time.Millisecond
	create := func(db *DB, name string) {
		_, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"name": name})
		require.NoError(t, err)
	}
	source, err := Open(t.TempDir(), cfg)
	require.NoError(t, err)
	create(source, "in the backup")
	backup := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, source.Backup(t.Context(), backup))
	require.NoError(t, source.Close())
	for _, used := range []bool{false, true} {
		t.Run(fmt.Sprintf("written to before=%v", used), func(t *testing.T) {
			dir := t.TempDir()
			valid := func() string {
				point, err := recoverySource(dir, nil).RecoveryPoint(t.Context())
				if err != nil {
					return "" // a check is moving files
				}
				return point.Path
			}
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			if used {
				create(db, "replaced")
				require.Eventually(t, func() bool { return valid() != "" }, 20*time.Second, 5*time.Millisecond)
			}
			require.NoError(t, db.Restore(t.Context(), backup))
			require.Eventually(t, func() bool { return valid() != "" }, 20*time.Second, 5*time.Millisecond)
			require.NoError(t, os.Remove(valid()))
			create(db, "after the restore")
			require.Eventually(t, func() bool { return valid() != "" }, 20*time.Second, 5*time.Millisecond)
			require.NoError(t, db.Close())
			require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("damaged"), 0o600))
			db, err = Open(dir, cfg)
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			names, err := db.ExecuteCypher(t.Context(), "MATCH (d:Doc) RETURN d.name ORDER BY d.name", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"after the restore"}, {"in the backup"}}, names.Rows)
		})
	}
}

// If the store is damaged and one of its journal files as well, a rebuild would
// lack acknowledged writes. The automatic recovery says which file and record it
// cannot read, and leaves everything as it was.
func TestAutomaticRecoveryRefusesAJournalWithAHole(t *testing.T) {
	cfg := plaintextTestConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Database.AsyncWritesEnabled = false
	cfg.Database.WALSnapshotInterval = 10 * time.Millisecond
	dir := t.TempDir()
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	create := func(name string) {
		_, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"name": name})
		require.NoError(t, err)
	}
	create("in the snapshot")
	require.Eventually(t, func() bool { return len(recoverySnapshots(t, dir)) > 0 }, 20*time.Second, 5*time.Millisecond)
	for i := range 5 {
		create(fmt.Sprintf("behind it %d", i))
	}
	require.NoError(t, db.Close())
	wal, err := storage.NewWAL(filepath.Join(dir, "wal"), nil)
	require.NoError(t, err)
	last := wal.Sequence()
	require.NoError(t, wal.Close())
	active, segments := filepath.Join(dir, "wal", "wal.log"), filepath.Join(dir, "wal", "segments")
	raw, err := os.ReadFile(active)
	require.NoError(t, err)
	size := func(at int) int { return int(raw[at+5]) | int(raw[at+6])<<8 | int(raw[at+7])<<16 }
	second := (9 + size(0) + 12 + 7) / 8 * 8
	raw[second+13+size(second)] ^= 1 // the trailer of the second record
	require.NoError(t, os.MkdirAll(segments, 0o755))
	entries, err := storage.ReadWALEntries(t.Context(), active, nil)
	require.NoError(t, err)
	finished := filepath.Join(segments, fmt.Sprintf("seg-%020d-%020d.wal", entries[0].Sequence, last))
	require.NoError(t, os.WriteFile(finished, raw, 0o600))
	require.NoError(t, os.Remove(active))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("damaged"), 0o600))

	_, err = Open(dir, cfg)
	require.ErrorIs(t, err, storage.ErrWALCorrupted)
	require.ErrorContains(t, err, filepath.Base(finished))
	require.ErrorContains(t, err, fmt.Sprintf("goes up to record %d", last))
	kept, err := os.ReadFile(finished)
	require.NoError(t, err)
	require.Equal(t, raw, kept)
	moved, err := filepath.Glob(dir + ".corrupted-*")
	require.NoError(t, err)
	require.Empty(t, moved, "the store stays where it is")
}
