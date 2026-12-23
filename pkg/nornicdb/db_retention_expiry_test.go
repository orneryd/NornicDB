package nornicdb

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	nornicConfig "github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/retention"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const retentionArchiveMarker = "retention-archive-marker"

func retentionExpiryConfig(dataDir string) *Config {
	cfg := plaintextTestConfig()
	cfg.Database.DataDir = dataDir
	cfg.Database.AsyncWritesEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.EmbeddingEnabled = false
	cfg.Compliance.RetentionEnabled = true
	cfg.Compliance.RetentionAutoDelete = false
	cfg.Retention.SweepIntervalSeconds = 3600
	return cfg
}

func createExpiredRetentionNode(t *testing.T, db *DB, id, subject, label string, created time.Time) {
	t.Helper()
	_, err := db.GetStorage().CreateNode(t.Context(), &storage.Node{
		ID:        storage.NodeID(id),
		Labels:    []string{label},
		CreatedAt: created,
		Properties: map[string]any{
			"owner_id": subject,
			"marker":   retentionArchiveMarker,
		},
	})
	require.NoError(t, err)
}

func requireRetentionNodePresent(t *testing.T, db *DB, id string) {
	t.Helper()
	_, err := db.GetStorage().GetNode(t.Context(), storage.NodeID(id))
	require.NoError(t, err)
}

func requireRetentionNodeDeleted(t *testing.T, db *DB, id string) {
	t.Helper()
	_, err := db.GetStorage().GetNode(t.Context(), storage.NodeID(id))
	require.ErrorIs(t, err, storage.ErrNotFound)
}

func requireRetentionArchive(t *testing.T, archiveDir, id string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(archiveDir, id+".json"))
	require.NoError(t, err)
	require.Contains(t, string(data), retentionArchiveMarker)
}

func requireNoRetentionArchive(t *testing.T, archiveDir, id string) {
	t.Helper()
	_, err := os.Stat(filepath.Join(archiveDir, id+".json"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestRetentionAutoDeleteFalseArchivesAndRetainsExpiredNodes(t *testing.T) {
	now := time.Now().UTC()

	t.Run("config default policy", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := retentionExpiryConfig(dataDir)
		cfg.Compliance.RetentionPolicyDays = 1

		db, err := Open(dataDir, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		createExpiredRetentionNode(t, db, "expired", "expired-subject", "User", now.Add(-48*time.Hour))
		db.RunRetentionSweep(t.Context())

		requireRetentionNodePresent(t, db, "expired")
		requireRetentionArchive(t, filepath.Join(dataDir, "archive"), "expired")
	})

	t.Run("inline custom policy", func(t *testing.T) {
		dataDir := t.TempDir()
		archiveDir := filepath.Join(dataDir, "custom-archive")
		cfg := retentionExpiryConfig(dataDir)
		cfg.Retention.Policies = []nornicConfig.RetentionPolicyConfig{{
			ID:            "custom-user",
			Name:          "Custom User Policy",
			Category:      string(retention.CategoryUser),
			RetentionDays: 1,
			ArchivePath:   archiveDir,
			Active:        boolPtr(true),
			Description:   "custom policy without archive-before-delete",
		}}

		db, err := Open(dataDir, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		createExpiredRetentionNode(t, db, "expired", "expired-subject", "User", now.Add(-48*time.Hour))
		db.RunRetentionSweep(t.Context())

		requireRetentionNodePresent(t, db, "expired")
		requireRetentionArchive(t, archiveDir, "expired")
	})

	t.Run("persisted policy", func(t *testing.T) {
		dataDir := t.TempDir()
		manager := retention.NewManager()
		require.NoError(t, manager.AddPolicy(&retention.Policy{
			ID:              "persisted-user",
			Name:            "Persisted User Policy",
			Category:        retention.CategoryUser,
			RetentionPeriod: retention.RetentionPeriod{Duration: 24 * time.Hour},
			Active:          true,
		}))
		require.NoError(t, manager.SavePolicies(filepath.Join(dataDir, "retention-policies.json")))
		cfg := retentionExpiryConfig(dataDir)

		db, err := Open(dataDir, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		createExpiredRetentionNode(t, db, "expired", "expired-subject", "User", now.Add(-48*time.Hour))
		db.RunRetentionSweep(t.Context())

		requireRetentionNodePresent(t, db, "expired")
		requireRetentionArchive(t, filepath.Join(dataDir, "archive"), "expired")
	})
}

func TestRetentionAutoDeleteFalsePreservesProtectionAndGDPRErasure(t *testing.T) {
	dataDir := t.TempDir()
	cfg := retentionExpiryConfig(dataDir)
	cfg.Compliance.RetentionPolicyDays = 1
	cfg.Retention.ExcludedLabels = []string{"AuditLog"}

	db, err := Open(dataDir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	old := time.Now().UTC().Add(-48 * time.Hour)
	createExpiredRetentionNode(t, db, "excluded", "excluded-subject", "AuditLog", old)
	createExpiredRetentionNode(t, db, "held", "held-subject", "User", old)
	createExpiredRetentionNode(t, db, "erased", "erase-subject", "User", old)
	createExpiredRetentionNode(t, db, "archived", "archive-subject", "User", old)

	rm := db.GetRetentionManager()
	require.NotNil(t, rm)
	require.NoError(t, rm.PlaceLegalHold(&retention.LegalHold{
		ID:          "hold-1",
		Description: "preserve held subject",
		PlacedBy:    "test",
		SubjectIDs:  []string{"held-subject"},
	}))

	db.RunRetentionSweep(t.Context())

	requireRetentionNodePresent(t, db, "excluded")
	requireNoRetentionArchive(t, filepath.Join(dataDir, "archive"), "excluded")
	requireRetentionNodePresent(t, db, "held")
	requireNoRetentionArchive(t, filepath.Join(dataDir, "archive"), "held")
	requireRetentionNodePresent(t, db, "archived")
	requireRetentionArchive(t, filepath.Join(dataDir, "archive"), "archived")

	eraseRequest, err := rm.CreateErasureRequest("erase-subject", "erase@example.com")
	require.NoError(t, err)
	records, err := db.CollectSubjectRetentionRecords(t.Context(), "erase-subject")
	require.NoError(t, err)
	require.Len(t, records, 1)
	require.NoError(t, rm.ProcessErasure(t.Context(), eraseRequest.ID, records))
	completed, err := rm.GetErasureRequest(eraseRequest.ID)
	require.NoError(t, err)
	require.Equal(t, retention.ErasureStatusCompleted, completed.Status)
	requireRetentionNodeDeleted(t, db, "erased")

	heldRequest, err := rm.CreateErasureRequest("held-subject", "")
	require.NoError(t, err)
	heldRecords, err := db.CollectSubjectRetentionRecords(t.Context(), "held-subject")
	require.NoError(t, err)
	require.Len(t, heldRecords, 1)
	require.NoError(t, rm.ProcessErasure(t.Context(), heldRequest.ID, heldRecords))
	partial, err := rm.GetErasureRequest(heldRequest.ID)
	require.NoError(t, err)
	require.Equal(t, retention.ErasureStatusPartial, partial.Status)
	requireRetentionNodePresent(t, db, "held")
}

func TestRetentionAutoDeleteTrueStillDeletesExpiredNodes(t *testing.T) {
	dataDir := t.TempDir()
	cfg := retentionExpiryConfig(dataDir)
	cfg.Compliance.RetentionAutoDelete = true
	cfg.Compliance.RetentionPolicyDays = 1

	db, err := Open(dataDir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	now := time.Now().UTC()
	createExpiredRetentionNode(t, db, "expired", "expired-subject", "User", now.Add(-48*time.Hour))
	createExpiredRetentionNode(t, db, "recent", "recent-subject", "User", now)
	db.RunRetentionSweep(t.Context())

	requireRetentionNodeDeleted(t, db, "expired")
	requireRetentionNodePresent(t, db, "recent")
	requireNoRetentionArchive(t, filepath.Join(dataDir, "archive"), "expired")
}

func boolPtr(v bool) *bool {
	return &v
}
