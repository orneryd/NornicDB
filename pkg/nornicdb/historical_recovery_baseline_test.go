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

// The fixture was written by b6d8e762a: its snapshot contains Before, while
// the acknowledged later Cypher transaction contains After but only begin and
// commit markers in the historical WAL. Upgrade must establish a new recovery
// baseline before the current store can serve traffic.
func TestHistoricalUpgradePublishesRecoverableBaseline(t *testing.T) {
	for _, autoCompaction := range []bool{false, true} {
		t.Run(map[bool]string{false: "manual-compaction", true: "automatic-compaction"}[autoCompaction], func(t *testing.T) {
			dir := fixtureowner.ExtractZip(t, filepath.Join("testdata", "s05-b6-recovery.zip"), "data/")
			cfg := DefaultConfig()
			cfg.Memory.EmbeddingEnabled = false
			cfg.Memory.AutoLinksEnabled = false
			cfg.Memory.DecayEnabled = false
			cfg.Database.AllowStorageUpgrade = true
			cfg.Database.WALAutoCompactionEnabled = autoCompaction
			cfg.Database.WALSnapshotInterval = time.Hour

			assertAfter := func(db *DB) {
				t.Helper()
				result, err := db.ExecuteCypher(t.Context(), "MATCH (n:After {uid:'after'}) RETURN n.value", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{"must-recover"}}, result.Rows)
			}
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			assertAfter(db)
			require.NoError(t, db.Close())
			pending, err := historicalRecoveryBaselineIsPending(dir)
			require.NoError(t, err)
			require.False(t, pending)

			// Model a later Badger failure after the successful upgrade. Recovery
			// may only use the snapshots and WAL that successful Open left behind.
			require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("bad manifest"), 0600))
			db, err = Open(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			assertAfter(db)
		})
	}
}

func TestHistoricalRecoveryBaselinePendingRefusesRebuild(t *testing.T) {
	dir := fixtureowner.ExtractZip(t, filepath.Join("testdata", "s05-b6-recovery.zip"), "data/")
	cfg := DefaultConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Database.AllowStorageUpgrade = true
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	// A pending marker models a process that stopped between migration and
	// snapshot publication. Corruption at that point cannot be repaired from
	// a potentially stale historical snapshot and transaction-only WAL.
	require.NoError(t, markHistoricalRecoveryBaselinePending(dir))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("bad manifest"), 0600))
	db, err = Open(dir, cfg)
	require.Nil(t, db)
	require.ErrorContains(t, err, "recovery baseline is pending")
	pending, err := historicalRecoveryBaselineIsPending(dir)
	require.NoError(t, err)
	require.True(t, pending)
	_, err = os.Stat(filepath.Join(dir, "MANIFEST"))
	require.NoError(t, err, "failed rebuild must preserve the original store")
}

func TestOldSnapshotWithoutSchemaRefusesAutomaticRebuild(t *testing.T) {
	dir := fixtureowner.ExtractZip(t, filepath.Join("testdata", "s05-b6-recovery.zip"), "data/")
	cfg := DefaultConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Database.AllowStorageUpgrade = true
	require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("bad manifest"), 0600))
	db, err := Open(dir, cfg)
	require.Nil(t, db)
	require.ErrorContains(t, err, "recovery baseline is pending")
	pending, err := historicalRecoveryBaselineIsPending(dir)
	require.NoError(t, err)
	require.True(t, pending)
}

func TestSchemaRecoveryBaselineSelectsSnapshotSequence(t *testing.T) {
	dir := t.TempDir()
	snapshots := filepath.Join(dir, "snapshots")
	require.NoError(t, os.MkdirAll(snapshots, 0o700))
	source := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	current := filepath.Join(snapshots, "snapshot-current.json")
	legacy := filepath.Join(snapshots, "snapshot-legacy.json")
	require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), source, current, storage.SnapshotOptions{Sequence: 2}))
	require.NoError(t, os.WriteFile(legacy, []byte(`{"sequence":1,"nodes":[],"edges":[],"version":"1.0"}`), 0o600))
	now := time.Now()
	require.NoError(t, os.Chtimes(current, now.Add(-time.Minute), now.Add(-time.Minute)))
	require.NoError(t, os.Chtimes(legacy, now, now))
	needs, err := needsSchemaRecoveryBaseline(t.Context(), dir, nil)
	require.NoError(t, err)
	require.False(t, needs, "a newer v3 sequence must win over a newer v2 file time")
	require.NoError(t, requireSchemaRecoverySnapshot(t.Context(), dir, nil))

	require.NoError(t, os.WriteFile(legacy, []byte(`{"sequence":3,"nodes":[],"edges":[],"version":"1.0"}`), 0o600))
	require.NoError(t, os.Chtimes(legacy, now.Add(-time.Minute), now.Add(-time.Minute)))
	needs, err = needsSchemaRecoveryBaseline(t.Context(), dir, nil)
	require.NoError(t, err)
	require.True(t, needs, "a newer legacy sequence requires a v3 baseline")
	require.ErrorContains(t, requireSchemaRecoverySnapshot(t.Context(), dir, nil), "not NDS2 v3")
}

func TestHistoricalEncryptedUpgradePublishesSchemaCapableBaseline(t *testing.T) {
	dir := fixtureowner.ExtractZip(t, filepath.Join("testdata", "s05-b6-encrypted-upgrade.zip"), "data/")
	before, err := filepath.Glob(filepath.Join(dir, "snapshots", "snapshot-*.json"))
	require.NoError(t, err)
	require.Len(t, before, 1)

	cfg := DefaultConfig()
	cfg.Database.EncryptionEnabled = true
	cfg.Database.EncryptionPassword = "historical-fixture-password"
	cfg.Database.AllowStorageUpgrade = true
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.DecayEnabled = false
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	result, err := db.ExecuteCypher(t.Context(), "MATCH (n:After {uid:'after'}) RETURN n.value", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"must-recover"}}, result.Rows)
	require.NoError(t, db.Close())

	after, err := filepath.Glob(filepath.Join(dir, "snapshots", "snapshot-*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, after, "upgrading an encrypted store must retain a recovery snapshot")
	var schemaCapable bool
	for _, path := range after {
		current, inspectErr := storage.SnapshotCarriesSchemaFormat(path, db.isolatedStoreEncryptionKey)
		require.NoError(t, inspectErr)
		schemaCapable = schemaCapable || current
	}
	require.True(t, schemaCapable, "upgrade must publish a schema-capable recovery baseline")
	pending, err := historicalRecoveryBaselineIsPending(dir)
	require.NoError(t, err)
	require.False(t, pending)
}

// A current reader cannot infer the contents of the acknowledged After
// transaction from the historical journal. Keep the source available to the
// operator and exercise recovery from a complete, independent copy.
func TestHistoricalDamageBeforeUpgrade(t *testing.T) {
	fixture := filepath.Join("testdata", "s05-b6-recovery.zip")
	dir := fixtureowner.ExtractZip(t, fixture, "data/")
	cfg := DefaultConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Database.AllowStorageUpgrade = true
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "true")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("bad manifest"), 0600))
	files := map[string][]byte{}
	for _, name := range []string{"MANIFEST", "000003.sst", "wal/wal.log", "snapshots/snapshot-20261126-034042.578343000.json"} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		files[name] = b
	}
	for range 2 {
		db, err := Open(dir, cfg)
		require.Nil(t, db)
		var unavailable *StoreUnavailableError
		require.ErrorAs(t, err, &unavailable)
		require.Equal(t, RecoveryPhaseInspect, unavailable.Status.Phase)
		require.Equal(t, dir, unavailable.Status.SourceDataDir)
		require.ErrorContains(t, err, "recovery baseline is pending")
		require.ErrorContains(t, err, "verified backup")
		require.ErrorContains(t, err, "manifest")
		pending, err := historicalRecoveryBaselineIsPending(dir)
		require.NoError(t, err)
		require.True(t, pending)
		for name, want := range files {
			b, err := os.ReadFile(filepath.Join(dir, name))
			require.NoError(t, err)
			require.Equal(t, want, b, name)
		}
	}
	restored := fixtureowner.ExtractZip(t, fixture, "data/")
	for range 2 {
		db, err := Open(restored, cfg)
		require.NoError(t, err)
		result, err := db.ExecuteCypher(t.Context(), "MATCH (n:After {uid:'after'}) RETURN n.value", nil)
		closeErr := db.Close()
		require.NoError(t, err)
		require.NoError(t, closeErr)
		require.Equal(t, [][]any{{"must-recover"}}, result.Rows)
		cfg.Database.AllowStorageUpgrade = false
	}
	pending, err := historicalRecoveryBaselineIsPending(restored)
	require.NoError(t, err)
	require.False(t, pending)
}
