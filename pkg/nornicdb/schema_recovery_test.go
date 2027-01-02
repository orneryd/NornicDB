package nornicdb

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Rebuilding the public DB after MANIFEST damage must preserve schema at the
// snapshot cut and every acknowledged schema change after that cut.
func TestOpenRebuildRetainsSchemaBeforeAndAfterSnapshot(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.EmbeddingDimensions = 2
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Database.WALSnapshotInterval = time.Hour
	db, err := Open(root, cfg)
	require.NoError(t, err)
	exec := func(query string) {
		t.Helper()
		_, err := db.ExecuteCypher(t.Context(), query, nil)
		require.NoError(t, err, query)
	}
	exec("CREATE (:Doc {id:'one', vec:[1.0, 0.0], kind:'a'})")
	exec("CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE")
	exec("CREATE INDEX doc_kind FOR (n:Doc) ON (n.kind)")
	w, ok := db.GetBaseStorageForManager().(*storage.WALEngine)
	require.True(t, ok)
	require.NoError(t, w.CreateRecoveryBaseline(t.Context(), filepath.Join(root, "snapshots")))
	exec("CREATE VECTOR INDEX docvec FOR (n:Doc) ON (n.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}")
	exec("CREATE INDEX doc_late FOR (n:Doc) ON (n.late)")
	require.NoError(t, db.Close())
	require.NoError(t, os.WriteFile(filepath.Join(root, "MANIFEST"), []byte("damaged"), 0600))
	db, err = Open(root, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	definition, err := storage.NewNamespacedEngine(db.GetBaseStorageForManager(), db.defaultDatabaseName()).GetSchema().ExportDefinition(t.Context())
	require.NoError(t, err)
	require.Len(t, definition.Constraints, 1)
	require.Len(t, definition.PropertyIndexes, 2)
	require.Len(t, definition.VectorIndexes, 1)
	_, err = db.ExecuteCypher(t.Context(), "CREATE (:Doc {id:'one'})", nil)
	require.Error(t, err, "restored UNIQUE constraint must reject a duplicate")
	// Schema replay finishes before asynchronous search-index warmup. Preserve
	// the vector readback assertion after the service reports that build ready.
	require.Eventually(t, func() bool {
		status := db.GetDatabaseSearchStatus(db.defaultDatabaseName())
		return status.Initialized && status.Ready
	}, 30*time.Second, 100*time.Millisecond, "restored vector index must become ready")
	vectorResult, err := db.ExecuteCypher(t.Context(), "CALL db.index.vector.queryNodes('docvec', 1, [1.0, 0.0]) YIELD node RETURN node.id", nil)
	require.NoError(t, err, "restored vector schema must be usable")
	require.Equal(t, [][]any{{"one"}}, vectorResult.Rows)
}

func TestOpenRebuildDoesNotResurrectDroppedNamespace(t *testing.T) {
	root := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false
	db, err := Open(root, cfg)
	require.NoError(t, err)
	w, ok := db.GetBaseStorageForManager().(*storage.WALEngine)
	require.True(t, ok)
	space := storage.NewNamespacedEngine(w, "retired")
	_, err = space.CreateNode(t.Context(), &storage.Node{ID: "one", Labels: []string{"Doc"}, Properties: map[string]any{"id": "one"}})
	require.NoError(t, err)
	require.NoError(t, space.GetSchema().ReplaceDefinitionDurable(t.Context(), space, &storage.SchemaDefinition{
		Constraints: []storage.Constraint{{Name: "doc_id", Type: storage.ConstraintUnique, Label: "Doc", Properties: []string{"id"}, OwnedIndex: "doc_id"}},
	}))
	require.NoError(t, w.CreateRecoveryBaseline(t.Context(), filepath.Join(root, "snapshots")))
	_, _, err = w.DeleteByPrefix("retired:")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	require.NoError(t, os.WriteFile(filepath.Join(root, "MANIFEST"), []byte("damaged"), 0600))
	db, err = Open(root, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	space = storage.NewNamespacedEngine(db.GetBaseStorageForManager(), "retired")
	_, err = space.GetNode(t.Context(), "one")
	require.ErrorIs(t, err, storage.ErrNotFound)
	definition, err := space.GetSchema().ExportDefinition(t.Context())
	require.NoError(t, err)
	require.Empty(t, definition.Constraints)
}

func TestIsolatedStoreUpgradePublishesSchemaRecoveryBaseline(t *testing.T) {
	testIsolatedStoreRecovery(t, false, "true")
}

func TestIsolatedStoreForcedRecoveryWithMissingTable(t *testing.T) {
	testIsolatedStoreRecovery(t, true, "true")
}

func TestIsolatedStoreDefaultRecoveryWithMissingTable(t *testing.T) {
	testIsolatedStoreRecovery(t, true, "")
}
func testIsolatedStoreRecovery(t *testing.T, missingTable bool, setting string) {
	root := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false
	db, err := Open(root, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	_, dir, err := storage.CreatePreparedDatabaseDirectory(root, "legacy")
	require.NoError(t, err)
	native, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: dir, EncryptionKey: db.isolatedStoreEncryptionKey}))
	require.NoError(t, err)
	space := storage.NewNamespacedEngine(native, "legacy")
	_, err = space.CreateNode(t.Context(), &storage.Node{ID: "one", Labels: []string{"Doc"}, Properties: map[string]any{"id": "one"}})
	require.NoError(t, err)
	require.NoError(t, space.GetSchema().ReplaceDefinitionDurable(t.Context(), space, &storage.SchemaDefinition{
		Constraints: []storage.Constraint{{Name: "doc_id", Type: storage.ConstraintUnique, Label: "Doc", Properties: []string{"id"}, OwnedIndex: "doc_id"}},
	}))
	require.NoError(t, native.Close())
	seal := storage.PreparedDatabase{Database: "legacy", Nodes: 1}
	require.NoError(t, storage.SealPreparedDatabase(dir, seal))
	engine, err := db.openIsolatedStore(t.Context(), dir, "legacy", nil, &seal, false, false)
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	point, err := recoverySource(dir, db.isolatedStoreEncryptionKey).RecoveryPoint(t.Context())
	require.NoError(t, err)
	current, err := storage.SnapshotCarriesSchemaFormat(point.Path, db.isolatedStoreEncryptionKey)
	require.NoError(t, err)
	require.True(t, current)
	if missingTable {
		t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "true")
		owner, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: dir, EncryptionKey: db.isolatedStoreEncryptionKey}))
		require.NoError(t, err)
		other, err := db.openIsolatedStore(t.Context(), dir, "legacy", nil, &seal, false, false)
		if other != nil {
			_ = other.Close()
		}
		require.ErrorContains(t, err, "Another process is using this Badger database")
		require.NoError(t, owner.Close())
	}
	pending, err := historicalRecoveryBaselineIsPending(dir)
	require.NoError(t, err)
	require.False(t, pending)
	if missingTable {
		tables, err := filepath.Glob(filepath.Join(dir, "*.sst"))
		require.NoError(t, err)
		require.NotEmpty(t, tables)
		require.NoError(t, os.Remove(tables[0]))
		{
			t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "false")
			failed, openErr := db.openIsolatedStore(t.Context(), dir, "legacy", nil, &seal, false, false)
			if failed != nil {
				_ = failed.Close()
			}
			require.Error(t, openErr)
			require.Nil(t, failed)
		}
		t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", setting)
	} else {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("damaged"), 0600))
	}
	db.config.Database.AllowStorageUpgrade = true
	require.NoError(t, os.Rename(point.Path, point.Path+".saved"))
	failed, openErr := db.openIsolatedStore(t.Context(), dir, "legacy", nil, &seal, false, false)
	if failed != nil {
		_ = failed.Close()
	}
	require.Error(t, openErr)
	require.Nil(t, failed)
	require.NoFileExists(t, historicalRecoveryBaselinePath(dir))
	require.NoError(t, os.Rename(point.Path+".saved", point.Path))
	engine, err = db.openIsolatedStore(t.Context(), dir, "legacy", nil, &seal, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	space = storage.NewNamespacedEngine(engine, "legacy")
	_, err = space.GetNode(t.Context(), "one")
	require.NoError(t, err)
	definition, err := space.GetSchema().ExportDefinition(t.Context())
	require.NoError(t, err)
	require.Len(t, definition.Constraints, 1)
}
