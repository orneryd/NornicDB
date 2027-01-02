package nornicdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Full backups of a server while its clients write to one database and then to
// another, and while databases with stores of their own are created and dropped.
func TestFullBackupBesideCreatedAndDroppedDatabases(t *testing.T) {
	db, manager := openTwoStores(t)
	setEmbeddingPaused(t, db, true)
	first, second := storeOf(t, manager, "own"), storeOf(t, manager, "shared")
	set := func(engine storage.Engine, id string, value int64) error {
		return engine.UpdateNode(context.Background(), storage.NodeUpdateRequest{After: &storage.Node{ID: storage.NodeID(id), Properties: map[string]any{"v": value}}})
	}
	for name, engine := range map[string]storage.Engine{"own": first, "shared": second} {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(name + ":value"), Properties: map[string]any{"v": int64(0)}})
		require.NoError(t, err)
	}
	stop := make(chan struct{})
	var running sync.WaitGroup
	defer running.Wait()
	halt := sync.OnceFunc(func() { close(stop) })
	defer halt()
	repeat := func(work func(n int64) error) {
		running.Go(func() {
			for n := int64(1); ; n++ {
				select {
				case <-stop:
					return
				default:
					if err := work(n); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
	}
	repeat(func(n int64) error {
		if err := set(first, "own:value", n); err != nil {
			return err
		}
		return set(second, "shared:value", n)
	})
	repeat(func(n int64) error {
		name := fmt.Sprintf("passing%d", n)
		if err := manager.CreateDatabase(context.Background(), multidb.DatabaseCreateRequest{Name: name, Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated}}); err != nil {
			return err
		}
		return manager.DropDatabase(context.Background(), name)
	})
	target, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	for n := range 12 {
		path := filepath.Join(t.TempDir(), "full.backup")
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		require.NoError(t, manager.WithBackupCatalog(ctx, func(catalog multidb.BackupCatalog) error { return catalog.Write(ctx, path, nil) }))
		cancel()
		file, err := os.Open(path)
		require.NoError(t, err)
		archive, err := storage.ReadDatabaseBackupArchive(file)
		require.NoError(t, err)
		values := map[string]int64{}
		for id := range archive.Stores {
			member, err := archive.OpenMember(id, nil)
			require.NoError(t, err)
			require.NoError(t, target.RestoreFrom(t.Context(), member))
			for _, name := range []string{"own", "shared"} {
				if node, err := target.GetNode(t.Context(), storage.NodeID(name+":value")); err == nil {
					values[name] = node.Properties["v"].(int64)
				}
			}
		}
		require.NoError(t, file.Close())
		require.Len(t, values, 2)
		require.GreaterOrEqual(t, values["own"], values["shared"], "backup %d", n)
		require.LessOrEqual(t, values["own"], values["shared"]+1, "backup %d", n)
	}
	halt()
}
