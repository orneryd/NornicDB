package nornicdb

import (
	"os"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestConfiguredDefaultFollowsCatalog(t *testing.T) {
	for _, layout := range []string{multidb.StorageShared, multidb.StorageIsolated} {
		t.Run(layout, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			open := func(name string) (*DB, *multidb.DatabaseManager) {
				cfg := plaintextTestConfig()
				cfg.Database.DefaultDatabase = name
				cfg.Memory.EmbeddingEnabled = false
				cfg.Compliance.RetentionEnabled = true
				cfg.Compliance.RetentionPolicyDays = 1
				cfg.Compliance.RetentionAutoDelete = true
				cfg.Retention.DefaultPolicies = false
				cfg.Retention.Policies = nil
				db, err := Open(dir, cfg)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				mc := multidb.DefaultConfig()
				mc.DefaultDatabase = name
				mc.IsolatedStores = db.IsolatedStoreConfig()
				m, err := multidb.NewDatabaseManager(db.LifetimeContext(), db.GetBaseStorageForManager(), mc)
				require.NoError(t, err)
				db.SetIsolatedStoresClose(m.CloseIsolatedStores)
				return db, m
			}
			db, m := open("nornic")
			require.NoError(t, m.CreateDatabase(ctx, multidb.DatabaseCreateRequest{Name: "second", Options: map[string]string{multidb.OptionStorageLayout: layout}}))
			other, err := m.GetStorage("second")
			require.NoError(t, err)
			_, err = other.CreateNode(ctx, &storage.Node{ID: "subject", Labels: []string{"Note"}, Properties: map[string]any{"owner_id": "subject", "text": "uniquecatalogmarker"}})
			require.NoError(t, err)
			_, err = other.CreateNode(ctx, &storage.Node{ID: "expired", Labels: []string{"User"}, CreatedAt: time.Now().Add(-10 * 24 * time.Hour), Properties: map[string]any{"owner_id": "expired"}})
			require.NoError(t, err)
			require.NoError(t, db.Close())
			reopened, catalog := open("second")
			selected, err := catalog.GetDatabase("second")
			require.NoError(t, err)
			require.True(t, selected.IsDefault)
			prior, err := catalog.GetDatabase("nornic")
			require.NoError(t, err)
			require.False(t, prior.IsDefault)
			data, err := reopened.ExportUserData(ctx, "subject", "json")
			require.NoError(t, err)
			require.Contains(t, string(data), "uniquecatalogmarker")
			require.Eventually(t, func() bool {
				hits, e := reopened.Search(ctx, "uniquecatalogmarker", nil, 5)
				return e == nil && len(hits) == 1
			}, 10*time.Second, 25*time.Millisecond)
			_, err = reopened.GetStorage().CreateNode(ctx, &storage.Node{ID: "written", Labels: []string{"Note"}})
			require.NoError(t, err)
			observed, err := catalog.GetStorage("second")
			require.NoError(t, err)
			reopened.RunRetentionSweep(ctx)
			_, err = observed.GetNode(ctx, "expired")
			require.ErrorIs(t, err, storage.ErrNotFound)
			require.NoError(t, reopened.DeleteUserData(ctx, "subject"))
			_, err = observed.GetNode(ctx, "subject")
			require.ErrorIs(t, err, storage.ErrNotFound)
			_, err = observed.GetNode(ctx, "written")
			require.NoError(t, err)
			if layout == multidb.StorageIsolated {
				_, err = storage.NewNamespacedEngine(reopened.GetBaseStorageForManager(), "second").GetNode(ctx, "written")
				require.ErrorIs(t, err, storage.ErrNotFound)
			}
			require.ErrorIs(t, catalog.DropDatabase(ctx, "second"), multidb.ErrCannotDropDefaultDB)
			require.NoError(t, reopened.Close())
			again, err := Open(dir, reopened.config)
			require.NoError(t, err)
			t.Cleanup(func() { _ = again.Close() })
			_, err = again.GetStorage().GetNode(ctx, "written")
			require.NoError(t, err)
			require.NoError(t, again.Close())
			if layout == multidb.StorageIsolated {
				path, err := storage.PreparedDatabaseDirectory(dir, selected.IsolatedStoreID)
				require.NoError(t, err)
				require.NoError(t, os.Rename(path, path+".missing"))
				broken, err := Open(dir, reopened.config)
				if broken != nil {
					_ = broken.Close()
				}
				require.Error(t, err)
				require.Nil(t, broken)
				require.NoError(t, os.Rename(path+".missing", path))
				recovered, err := Open(dir, reopened.config)
				require.NoError(t, err)
				require.NoError(t, recovered.Close())
			}
		})
	}
}
