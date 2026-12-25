package auth

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// After its records were replaced, a store whose records can't be read grants
// nothing, and the first request that can read them decides by the new ones.
func TestReplacedRoleRecordsGrantNothingUntilTheyAreRead(t *testing.T) {
	refused := errors.New("the records can't be read")
	for _, failing := range []string{"roles", "databases of the roles", "database privileges", "entitlements of the roles"} {
		t.Run(failing, func(t *testing.T) {
			system := newSystemEngine(t)
			faults := map[string]*storagefault.MutationFailureEngine{}
			engine := func(what string) storage.Engine {
				faults[what] = storagefault.NewMutationFailureEngine(system, "", refused, 0, WithStoreTransaction)
				return faults[what]
			}
			roles := NewRoleStore(engine("roles"))
			stores := RoleMutationStores{
				Allowlist:    NewAllowlistStore(engine("databases of the roles")),
				Privileges:   NewPrivilegesStore(engine("database privileges")),
				Entitlements: NewRoleEntitlementsStore(engine("entitlements of the roles")),
			}
			require.NoError(t, roles.CreateRoleWithStores(t.Context(), "tenant", []string{AllDatabases}, stores))
			require.NoError(t, stores.Entitlements.Set(t.Context(), "tenant", []string{"read", "write"}))
			require.NoError(t, stores.Entitlements.Set(t.Context(), "viewer", []string{"schema"}))
			require.NoError(t, stores.Privileges.SavePrivilege(t.Context(), "tenant", "a", true, true))
			access := func(role string) ResolvedAccess {
				open := stores.Allowlist.AllowedRoles([]string{role}, "a", nil)
				return ResolveDatabaseAccess(open, "a", stores.Privileges, stores.Entitlements)
			}
			require.Equal(t, ResolvedAccess{Read: true, Write: true}, access("tenant"))

			// The store is replaced: tenant may only read, and viewer reads again.
			other := RoleMutationStores{Allowlist: loadedAllowlist(t, system), Privileges: NewPrivilegesStore(system), Entitlements: NewRoleEntitlementsStore(system)}
			require.NoError(t, other.Allowlist.SaveRoleDatabases(t.Context(), "tenant", []string{"a"}))
			require.NoError(t, other.Privileges.SavePrivilege(t.Context(), "tenant", "a", true, false))
			require.NoError(t, other.Entitlements.Set(t.Context(), "viewer", nil))
			require.NoError(t, NewRoleStore(system).CreateRole(t.Context(), "added"))
			faults[failing].Select(storagefault.MutationList, "", 0)
			err := ReloadRoleRecords(t.Context(), roles, stores)
			require.ErrorIs(t, err, refused)
			require.ErrorContains(t, err, "the "+failing+" can't be read, and until they can ")

			want := ResolvedAccess{}
			if failing == "roles" {
				want.Read = true // the names of roles grant nothing
			}
			require.Equal(t, want, access("tenant"))
			require.Equal(t, want, access("viewer"))
			switch failing {
			case "roles":
				require.False(t, roles.Exists("tenant"))
				require.Equal(t, builtinRoleNames, ReadRoleCatalog(roles, nil).RoleNames)
			case "databases of the roles":
				require.Empty(t, stores.Allowlist.Allowlist())
				require.ErrorIs(t, stores.Allowlist.Refresh(t.Context()), refused)
			case "database privileges":
				require.Empty(t, stores.Privileges.Matrix())
				granted, found := stores.Privileges.Granted([]string{"tenant"}, "a")
				require.True(t, found, "an entry that grants nothing, not a missing one")
				require.Equal(t, ResolvedAccess{}, granted)
			case "entitlements of the roles":
				require.False(t, RolesAllow([]string{"admin"}, stores.Entitlements, "read"))
				require.Empty(t, PermissionsForRoles([]string{"admin", "tenant"}, stores.Entitlements))
			}

			faults[failing].Select("", "", 0)
			require.Equal(t, ResolvedAccess{Read: true}, access("tenant"))
			require.Equal(t, ResolvedAccess{Read: true}, access("viewer"))
			require.True(t, roles.Exists("added"))
		})
	}
}

// A store that follows its records keeps its own changes, whatever reads them
// at the same time, and reads nothing while nothing has changed.
func TestFollowedStoreKeepsItsOwnChanges(t *testing.T) {
	system := newSystemEngine(t)
	reads := storagefault.NewMutationFailureEngine(system, "", errors.New("read although nothing had changed"), 0, WithStoreTransaction)
	store := NewAllowlistStore(reads)
	require.NoError(t, FollowRoleRecords(t.Context(), system, nil, RoleMutationStores{Allowlist: store}))
	require.NoError(t, store.Load(t.Context()))
	require.NoError(t, NewRoleStore(system).CreateRole(t.Context(), "tenant"))
	const databases = 24
	var done sync.WaitGroup
	failures := make(chan error, databases)
	for i := range databases {
		name := fmt.Sprintf("d%d", i)
		done.Go(func() {
			err := store.AddDatabase(t.Context(), []string{"tenant"}, name)
			if err == nil && !store.CanAccessDatabaseForRoles([]string{"tenant"}, name) {
				err = fmt.Errorf("%s was added and doesn't open", name)
			}
			failures <- err
		})
	}
	done.Wait()
	for range databases {
		require.NoError(t, <-failures)
	}
	require.Len(t, store.Allowlist()["tenant"], databases)
	reads.Select(storagefault.MutationList, "", 0)
	require.Zero(t, testing.AllocsPerRun(100, func() {
		if !store.CanAccessDatabaseForRoles([]string{"tenant"}, "d1") {
			t.Error("the database doesn't open")
		}
	}))
}
