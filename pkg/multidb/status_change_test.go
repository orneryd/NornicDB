package multidb

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Background work is told of each database that can be used now and could not before, and
// the reverse, by whatever change of the catalog it is, once, and before that is answered.
func TestDatabasesAreAnnouncedWhenTheyComeAndGo(t *testing.T) {
	manager := newTestManager(t)
	ctx := t.Context()
	var told []string
	manager.OnStatusChange(func(name string, online bool) {
		_, err := manager.BackgroundGraphStore(name)
		require.Equal(t, online, err == nil, "%s can be used when it is announced, or can't any more", name)
		told = append(told, fmt.Sprintf("%s %t", name, online))
	})
	system := storage.NewNamespacedEngine(manager.inner, manager.config.SystemDatabase)
	var catalog *storage.Node
	for _, step := range []struct {
		name string
		do   func() error
		told []string
	}{
		{"created", func() error { return manager.CreateDatabase(ctx, DatabaseCreateRequest{Name: "one"}) }, []string{"one true"}},
		{"refused", func() error {
			require.Error(t, manager.CreateDatabase(ctx, DatabaseCreateRequest{Name: "one"}))
			return nil
		}, nil},
		{"given an alias", func() error { return manager.CreateAlias(ctx, "other", "one") }, nil},
		{"limited", func() error { return manager.SetDatabaseLimits(ctx, "one", nil) }, nil},
		{"stopped", func() error { return manager.SetDatabaseStatus(ctx, "one", "offline") }, []string{"one false"}},
		{"stopped again", func() error { return manager.SetDatabaseStatus(ctx, "one", "offline") }, nil},
		{"started", func() error { return manager.SetDatabaseStatus(ctx, "one", "online") }, []string{"one true"}},
		{"backed up", func() (err error) { catalog, err = system.GetNode(ctx, metadataNodeID); return err }, nil},
		{"dropped", func() error { return manager.DropDatabase(ctx, "one") }, []string{"one false"}},
		{"another", func() error { return manager.CreateDatabase(ctx, DatabaseCreateRequest{Name: "two"}) }, []string{"two true"}},
		{"restored", func() error {
			require.NoError(t, system.UpdateNode(ctx, storage.NodeUpdateRequest{After: catalog}))
			return manager.WithBackupCatalog(ctx, func(BackupCatalog) error { return manager.ReloadAfterRestore(ctx) })
		}, []string{"two false", "one true"}},
	} {
		told = nil
		require.NoError(t, step.do(), step.name)
		require.Equal(t, step.told, told, step.name)
	}
}
