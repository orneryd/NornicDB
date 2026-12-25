package auth

import (
	"testing"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// standbyReplicator is a node that may not write for the cluster.
type standbyReplicator struct{ replication.Replicator }

func (standbyReplicator) IsLeader() bool { return false }

// Each server of a cluster updates its own store of an earlier version. The
// creation of a role reaches the standby as one entry with the role and its
// list, so the standby never has a role whose list is still to come, and the
// running standby decides by them at once. Other
// changes of roles and lists are not replicated: the two stores differ, and no
// entry may depend on a record that only the primary has, because the standby
// would stop at it.
func TestStandbyUpdatesItselfAndGetsRolesWithTheirLists(t *testing.T) {
	ctx := t.Context()
	open := func(primaryOnly bool) (storage.Engine, *replication.StorageAdapter) {
		engine := runtimeFixtureOwner.Own(t, runtimeFixtureOwner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
		system := storage.NewNamespacedEngine(engine, "system")
		storeEarlierRole(t, system, "unlisted")
		storeEarlierRole(t, system, "listed")
		storeEarlierRecord(t, system, "admin", `[]`)
		if primaryOnly {
			// Lists set on the primary never reached the standby.
			storeEarlierRecord(t, system, "listed", `["a"]`)
			storeEarlierRecord(t, system, "left_behind", `["a"]`)
		}
		log, err := replication.NewStorageAdapterWithWAL(engine, t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, log.Close()) })
		return engine, log
	}
	primaryEngine, primaryLog := open(true)
	standbyEngine, standbyLog := open(false)
	primary := replication.NewStandaloneReplicator(replication.DefaultConfig(), primaryLog)
	require.NoError(t, primary.Start(ctx))
	t.Cleanup(func() { require.NoError(t, primary.Shutdown()) })
	primarySystem := storage.NewNamespacedEngine(replication.NewReplicatedEngine(primaryEngine, primary, 0), "system")
	standbySystem := storage.NewNamespacedEngine(replication.NewReplicatedEngine(standbyEngine, standbyReplicator{primary}, 0), "system")

	for _, system := range []storage.Engine{primarySystem, standbySystem} {
		store := loadedAllowlist(t, system)
		for range 2 {
			require.True(t, store.CanAccessDatabaseForRoles([]string{"admin"}, "b"))
			require.True(t, store.CanAccessDatabaseForRoles([]string{"unlisted"}, "b"))
			_, err := store.WriteExplicitAccess(ctx)
			require.NoError(t, err)
			store = loadedAllowlist(t, system)
		}
		require.Empty(t, store.ClosedRoles())
	}
	before := storedNodes(t, standbySystem)
	require.ErrorIs(t, NewRoleStore(standbySystem).CreateRole(ctx, "local"), replication.ErrNotLeader)
	require.Equal(t, before, storedNodes(t, standbySystem))

	// The standby's own stores run all the time; nothing here loads them again.
	running, runningRoles := NewAllowlistStore(standbySystem), NewRoleStore(standbySystem)
	require.NoError(t, FollowRoleRecords(ctx, standbySystem, runningRoles, RoleMutationStores{Allowlist: running}))
	require.NoError(t, running.Load(ctx))
	require.NoError(t, runningRoles.Load(ctx))

	store, roles := loadedAllowlist(t, primarySystem), NewRoleStore(primarySystem)
	require.NoError(t, roles.Load(ctx))
	stores := RoleMutationStores{Allowlist: store}
	create := func(name string, databases ...string) func() error {
		return func() error { return roles.CreateRoleWithStores(ctx, name, databases, stores) }
	}
	var applied uint64
	created := map[string][]string{}
	for _, change := range []struct {
		name    string
		creates string
		run     func() error
	}{
		{"create", "tenant", create("tenant", "a", "b")},
		{"narrow", "", func() error { return store.SaveRoleDatabases(ctx, "tenant", []string{"a"}) }},
		{"add", "", func() error { return store.AddDatabase(ctx, []string{"admin", "listed", "tenant"}, "c") }},
		{"create over a list left behind", "left_behind", create("left_behind")},
		{"rename", "", func() error { return roles.RenameRoleWithStores(ctx, "tenant", "renamed", stores) }},
		{"list of the renamed role", "", func() error { return store.SaveRoleDatabases(ctx, "renamed", []string{"d"}) }},
		{"delete", "", func() error { return roles.DeleteRoleWithStores(ctx, "listed", stores) }},
		{"create after all that", "last", create("last", AllDatabases)},
	} {
		require.NoError(t, change.run(), change.name)
		require.NoError(t, primaryLog.FlushWAL())
		entries, err := primaryLog.GetWALEntries(applied, 100)
		require.NoError(t, err)
		if change.creates == "" {
			require.Empty(t, entries, change.name)
			continue
		}
		require.Len(t, entries, 1, change.name)
		applied, err = replication.NewWALApplier(standbyLog).ApplyBatch(ctx, entries)
		require.NoError(t, err, change.name)
		created[change.creates] = store.Allowlist()[change.creates]
		standby := loadedAllowlist(t, standbySystem)
		require.Empty(t, standby.ClosedRoles(), change.name)
		for role, databases := range created {
			require.Equal(t, databases, standby.Allowlist()[role], "%s: %s", change.name, role)
			require.True(t, runningRoles.Exists(role), "%s: %s", change.name, role)
			require.Equal(t, databases, running.Allowlist()[role], "%s: %s", change.name, role)
			require.Equal(t, opensDatabase(databases, "a"), running.CanAccessDatabaseForRoles([]string{role}, "a"), "%s: %s", change.name, role)
		}
	}
}
