package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// earlierVersionOpens is how versions up to v1.5.5 read a stored record
// (databasesFromProperties and allowlistAllowsRole of v1.5.5): no record and
// an empty or unreadable list open every database.
func earlierVersionOpens(t *testing.T, system storage.Engine, role, database string) bool {
	t.Helper()
	node, err := system.GetNode(t.Context(), storage.NodeID(roleDbAccessPrefix+role))
	if errors.Is(err, storage.ErrNotFound) {
		return true
	}
	require.NoError(t, err)
	var databases []string
	if text, ok := node.Properties["databases"].(string); ok {
		_ = json.Unmarshal([]byte(text), &databases)
	}
	return len(databases) == 0 || slices.Contains(databases, database)
}

// storeEarlierRecord writes a list as an earlier version stored it.
func storeEarlierRecord(t *testing.T, system storage.Engine, role string, databases any) {
	t.Helper()
	require.NoError(t, putRoleRecord(t.Context(), system, &storage.Node{
		ID:         storage.NodeID(roleDbAccessPrefix + role),
		Labels:     []string{roleDbAccessLabel, roleDbAccessSystems},
		Properties: map[string]any{"role": role, "databases": databases},
	}, false))
}

func storeEarlierRole(t *testing.T, system storage.Engine, role string) {
	t.Helper()
	_, err := system.CreateNode(t.Context(), roleNode(role))
	require.NoError(t, err)
}

func loadedAllowlist(t *testing.T, system storage.Engine) *AllowlistStore {
	t.Helper()
	store := NewAllowlistStore(system)
	require.NoError(t, store.Load(t.Context()))
	return store
}

// withBuiltinLists adds the lists the built-in roles have from the start.
func withBuiltinLists(lists map[string][]string) map[string][]string {
	all := make(map[string][]string, len(lists)+len(builtinRoleNames))
	for _, role := range builtinRoleNames {
		all[role] = []string{AllDatabases}
	}
	maps.Copy(all, lists)
	return all
}

func storedNodes(t *testing.T, system storage.Engine) map[storage.NodeID]map[string]any {
	t.Helper()
	nodes, err := system.AllNodes(t.Context())
	require.NoError(t, err)
	stored := make(map[storage.NodeID]map[string]any, len(nodes))
	for _, node := range nodes {
		stored[node.ID] = node.Properties
	}
	return stored
}

// A list opens what it says, in this version and in an earlier one that reads
// the same record.
func TestRoleOpensWhatItsListSays(t *testing.T) {
	for _, test := range []struct {
		name      string
		databases []string
		opens     []string
		closed    []string
	}{
		{"all", []string{AllDatabases}, []string{"a", "b", "system", "created later"}, nil},
		{"names", []string{"a", "system"}, []string{"a", "system"}, []string{"b", "created later", "A", "", AllDatabases}},
		{"empty", []string{}, nil, []string{"a", "b", "system", "created later", "", AllDatabases}},
		{"nil", nil, nil, []string{"a", "b", "system", "created later", "", AllDatabases}},
	} {
		t.Run(test.name, func(t *testing.T) {
			system := newSystemEngine(t)
			roles := NewRoleStore(system)
			store := loadedAllowlist(t, system)
			require.NoError(t, roles.CreateRoleWithStores(t.Context(), "tenant", test.databases, RoleMutationStores{Allowlist: store}))
			for _, reader := range []*AllowlistStore{store, loadedAllowlist(t, system)} {
				mode := NewAllowlistDatabaseAccessMode(reader.Allowlist(), []string{"ROLE_Tenant"})
				for want, databases := range map[bool][]string{true: test.opens, false: test.closed} {
					for _, database := range databases {
						require.Equal(t, want, reader.CanAccessDatabaseForRoles([]string{"tenant"}, database), database)
						require.Equal(t, want, mode.CanAccessDatabase(database), database)
						require.Equal(t, want, mode.CanSeeDatabase(database), database)
						require.Equal(t, want, len(reader.AllowedRoles([]string{"tenant"}, database, nil)) == 1, database)
						if database != "" {
							require.Equal(t, want, earlierVersionOpens(t, system, "tenant", database), "an earlier version, database %q", database)
						}
					}
				}
			}
		})
	}
	mixed := []string{"a", AllDatabases}
	system := newSystemEngine(t)
	require.ErrorIs(t, NewRoleStore(system).CreateRoleWithStores(t.Context(), "tenant", mixed, RoleMutationStores{}), ErrInvalidDatabaseList)
	require.ErrorIs(t, loadedAllowlist(t, system).SaveRoleDatabases(t.Context(), "viewer", mixed), ErrInvalidDatabaseList)
	require.Empty(t, storedNodes(t, system), "a refused list changes nothing")
}

// No database can take the entry that stands for "none" as its name.
func TestNoDatabaseCanHaveTheReservedName(t *testing.T) {
	require.ErrorIs(t, storage.ValidateDatabaseNamespace(noDatabase), storage.ErrInvalidDatabaseName)
}

func TestUnreadableListOpensNothing(t *testing.T) {
	for name, properties := range map[string]map[string]any{
		"no list":            {"role": "tenant"},
		"list of other type": {"databases": int64(7)},
		"no JSON":            {"databases": `["a"`},
		"object":             {"databases": `{"a":true}`},
		"numbers":            {"databases": `["a",5]`},
		"flag of other type": {"databases": `[]`, allDatabasesProperty: "yes"},
		"all beside names":   {"databases": `["a"]`, allDatabasesProperty: true},
	} {
		for _, updated := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, updated %v", name, updated), func(t *testing.T) {
				system := newSystemEngine(t)
				if updated {
					_, err := loadedAllowlist(t, system).WriteExplicitAccess(t.Context())
					require.NoError(t, err)
				}
				storeEarlierRole(t, system, "tenant")
				_, err := system.CreateNode(t.Context(), &storage.Node{ID: roleDbAccessPrefix + "tenant", Labels: []string{roleDbAccessLabel}, Properties: properties})
				require.NoError(t, err)
				for range 2 {
					store := loadedAllowlist(t, system)
					require.Equal(t, []ClosedRole{{Role: "tenant", Reason: ClosedRoleUnreadableList}}, store.ClosedRoles())
					require.False(t, store.CanAccessDatabaseForRoles([]string{"tenant"}, "a"))
					require.True(t, store.CanAccessDatabaseForRoles([]string{"tenant", "viewer"}, "a"), "another role still counts")
					update, err := store.WriteExplicitAccess(t.Context())
					require.NoError(t, err)
					require.NotContains(t, update.OpensAll, "tenant")
				}
				node, err := system.GetNode(t.Context(), roleDbAccessPrefix+"tenant")
				require.NoError(t, err)
				require.Equal(t, properties, node.Properties, "a damaged record is left for the administrator")
			})
		}
	}
}

// earlierStore is a system database as an earlier version left it, with every
// way in which a role can say, or not say, which databases it opens.
func earlierStore(t *testing.T) (system storage.Engine, roles []string) {
	t.Helper()
	system = newSystemEngine(t)
	for _, role := range []string{"empty", "null", "unlisted", "listed", "star", "closed"} {
		storeEarlierRole(t, system, role)
	}
	storeEarlierRecord(t, system, "admin", `[]`)
	storeEarlierRecord(t, system, "viewer", `["a"]`)
	storeEarlierRecord(t, system, "empty", `[]`)
	storeEarlierRecord(t, system, "null", `null`)
	storeEarlierRecord(t, system, "listed", `["a","system"]`)
	storeEarlierRecord(t, system, "star", `["*"]`)
	storeEarlierRecord(t, system, "closed", `["no such database"]`)
	// Before roles had to exist to get entitlements, a name could work as a role.
	_, err := system.CreateNode(t.Context(), &storage.Node{ID: roleEntitlementPrefix + "namedonly", Labels: []string{roleEntitlementLabel}, Properties: map[string]any{"entitlements": `["read"]`}})
	require.NoError(t, err)
	return system, []string{"admin", "editor", "viewer", "empty", "null", "unlisted", "listed", "star", "closed", "namedonly"}
}

func requireSameAccess(t *testing.T, want map[string]bool, roles []string, opens func(role, database string) bool) {
	t.Helper()
	for key, access := range accessOf(roles, opens) {
		require.Equal(t, want[key], access, key)
	}
}

func accessOf(roles []string, opens func(role, database string) bool) map[string]bool {
	access := make(map[string]bool)
	for _, role := range roles {
		for _, database := range []string{"a", "b", "system", "created later"} {
			access[role+" on "+database] = opens(role, database)
		}
	}
	return access
}

func TestUpdateKeepsEveryRolesAccess(t *testing.T) {
	system, roles := earlierStore(t)
	before := accessOf(roles, func(role, database string) bool { return earlierVersionOpens(t, system, role, database) })
	require.True(t, before["unlisted on created later"])
	require.False(t, before["listed on b"])
	opens := func(store *AllowlistStore) func(role, database string) bool {
		return func(role, database string) bool { return store.CanAccessDatabaseForRoles([]string{role}, database) }
	}

	store := loadedAllowlist(t, system)
	requireSameAccess(t, before, roles, opens(store))
	update, err := store.WriteExplicitAccess(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"admin", "editor", "empty", "null", "unlisted", "namedonly"}, update.OpensAll)
	require.Equal(t, []string{"star"}, update.LostDatabase)
	requireSameAccess(t, before, roles, opens(store))
	require.Empty(t, store.ClosedRoles())

	// Every later start reads the same, and changes nothing.
	stored := storedNodes(t, system)
	next := loadedAllowlist(t, system)
	requireSameAccess(t, before, roles, opens(next))
	update, err = next.WriteExplicitAccess(t.Context())
	require.NoError(t, err)
	require.Empty(t, update)
	require.Equal(t, stored, storedNodes(t, system))

	// So does an earlier version, for these roles and for one closed since.
	requireSameAccess(t, before, roles, func(role, database string) bool { return earlierVersionOpens(t, system, role, database) })
	require.NoError(t, next.SaveRoleDatabases(t.Context(), "empty", nil))
	require.False(t, earlierVersionOpens(t, system, "empty", "a"))
	require.True(t, earlierVersionOpens(t, system, "admin", "a"))
}

// After the update an empty list and a missing one mean nothing, whoever
// stored them, and no later start turns them into "all" again.
func TestUpdatedStoreNeverReadsAnEmptyListAsAll(t *testing.T) {
	system := newSystemEngine(t)
	_, err := loadedAllowlist(t, system).WriteExplicitAccess(t.Context())
	require.NoError(t, err)
	storeEarlierRole(t, system, "unlisted")
	storeEarlierRole(t, system, "empty")
	storeEarlierRecord(t, system, "empty", `[]`)
	storeEarlierRecord(t, system, "viewer", `null`)
	for range 2 {
		store := loadedAllowlist(t, system)
		for _, role := range []string{"unlisted", "empty", "viewer"} {
			require.False(t, store.CanAccessDatabaseForRoles([]string{role}, "a"), role)
		}
		require.True(t, store.CanAccessDatabaseForRoles([]string{"admin"}, "a"))
		require.ElementsMatch(t, []ClosedRole{
			{Role: "unlisted", Reason: ClosedRoleWithoutList}, {Role: "empty", Reason: ClosedRoleEarlierVersion}, {Role: "viewer", Reason: ClosedRoleEarlierVersion},
		}, store.ClosedRoles())
		update, err := store.WriteExplicitAccess(t.Context())
		require.NoError(t, err)
		require.Empty(t, update)
	}
}

// The update is one transaction: stopped at any of its writes it leaves the
// store as it was, with everybody's access, and the next start completes it.
func TestInterruptedUpdateChangesNothing(t *testing.T) {
	for _, operation := range []storagefault.MutationOperation{storagefault.MutationCreate, storagefault.MutationUpdate} {
		for nth := 1; ; nth++ {
			system, roles := earlierStore(t)
			before := accessOf(roles, func(role, database string) bool { return earlierVersionOpens(t, system, role, database) })
			stored := storedNodes(t, system)
			store := loadedAllowlist(t, storagefault.NewMutationFailureEngine(system, operation, errRoleMutation, nth, WithStoreTransaction))
			_, err := store.WriteExplicitAccess(t.Context())
			if err == nil {
				require.Greater(t, nth, 1, "no %s was interrupted", operation)
				break
			}
			require.ErrorIs(t, err, errRoleMutation)
			require.Equal(t, stored, storedNodes(t, system), "%s %d", operation, nth)
			for _, reader := range []*AllowlistStore{store, loadedAllowlist(t, system)} {
				requireSameAccess(t, before, roles, func(role, database string) bool {
					return reader.CanAccessDatabaseForRoles([]string{role}, database)
				})
			}
			update, err := loadedAllowlist(t, system).WriteExplicitAccess(t.Context())
			require.NoError(t, err)
			require.Len(t, update.OpensAll, 6)
		}
	}
}

// A store that could not be updated at the start is updated by the first
// change of a list, so the change can't be misread later.
func TestFirstChangeOfAListCompletesTheUpdate(t *testing.T) {
	for name, change := range map[string]func(*RoleStore, *AllowlistStore) error{
		"save": func(_ *RoleStore, a *AllowlistStore) error {
			return a.SaveRoleDatabases(context.Background(), "listed", nil)
		},
		"add": func(_ *RoleStore, a *AllowlistStore) error {
			return a.AddDatabase(context.Background(), []string{"listed"}, "b")
		},
		"create": func(r *RoleStore, a *AllowlistStore) error {
			return r.CreateRoleWithStores(context.Background(), "new", nil, RoleMutationStores{Allowlist: a})
		},
	} {
		t.Run(name, func(t *testing.T) {
			system, _ := earlierStore(t)
			store, roles := loadedAllowlist(t, system), NewRoleStore(system)
			require.NoError(t, roles.Load(t.Context()))
			require.NoError(t, change(roles, store))
			explicit, err := databaseAccessExplicit(t.Context(), system)
			require.NoError(t, err)
			require.True(t, explicit)
			require.Equal(t, store.Allowlist(), loadedAllowlist(t, system).Allowlist())
			require.True(t, store.CanAccessDatabaseForRoles([]string{"unlisted"}, "b"))
			require.False(t, store.CanAccessDatabaseForRoles([]string{"new"}, "a"))
		})
	}
}

// A role and its list are one transaction, by whatever route it is created.
func TestRoleIsCreatedWithItsList(t *testing.T) {
	for name, create := range map[string]func(*RoleStore, RoleMutationStores) error{
		"default": func(r *RoleStore, _ RoleMutationStores) error { return r.CreateRole(context.Background(), "tenant") },
		"listed": func(r *RoleStore, stores RoleMutationStores) error {
			return r.CreateRoleWithStores(context.Background(), "tenant", []string{"a"}, stores)
		},
		"fine-grained": func(r *RoleStore, stores RoleMutationStores) error {
			runtime := &FineGrainedRuntime{roles: r, directory: stores}
			return runtime.CreateRole(context.Background(), "tenant")
		},
		"fine-grained copy": func(r *RoleStore, stores RoleMutationStores) error {
			runtime := &FineGrainedRuntime{roles: r, directory: stores}
			return runtime.CreateRoleCopy(context.Background(), "tenant", "source")
		},
	} {
		t.Run(name, func(t *testing.T) {
			system := newSystemEngine(t)
			require.NoError(t, NewRoleStore(system).CreateRoleWithStores(t.Context(), "source", []string{"b"}, RoleMutationStores{}))
			fault := storagefault.NewMutationFailureEngine(system, storagefault.MutationCreate, errRoleMutation, 0, WithStoreTransaction)
			fault.ID = roleDbAccessPrefix + "tenant"
			roles, store := NewRoleStore(fault), loadedAllowlist(t, system)
			require.NoError(t, roles.Load(t.Context()))
			stores, before := RoleMutationStores{Allowlist: store}, storedNodes(t, system)
			require.ErrorIs(t, create(roles, stores), errRoleMutation)
			require.Equal(t, before, storedNodes(t, system))
			require.False(t, roles.Exists("tenant"))
			require.NotContains(t, store.Allowlist(), "tenant")

			fault.Operation = ""
			require.NoError(t, create(roles, stores))
			want := map[string][]string{"default": nil, "listed": {"a"}, "fine-grained": nil, "fine-grained copy": {"b"}}[name]
			list, stored := loadedAllowlist(t, system).Allowlist()["tenant"]
			require.True(t, stored, "a role without databases has a list that says so")
			require.Equal(t, want, list)
			if name != "default" {
				require.Equal(t, want, store.Allowlist()["tenant"], "the live list follows")
			}
		})
	}
}

func TestRenamedAndDeletedRoleKeepOrLoseTheirList(t *testing.T) {
	for _, databases := range [][]string{{AllDatabases}, {"a"}, nil} {
		system := newSystemEngine(t)
		roles, store := NewRoleStore(system), loadedAllowlist(t, system)
		stores := RoleMutationStores{Allowlist: store}
		require.NoError(t, roles.CreateRoleWithStores(t.Context(), "tenant", databases, stores))
		require.NoError(t, roles.RenameRoleWithStores(t.Context(), "tenant", "renamed", stores))
		for _, reader := range []*AllowlistStore{store, loadedAllowlist(t, system)} {
			require.Equal(t, databases, reader.Allowlist()["renamed"])
			require.False(t, reader.CanAccessDatabaseForRoles([]string{"tenant"}, "a"))
		}
		require.NoError(t, roles.DeleteRoleWithStores(t.Context(), "renamed", stores))
		require.NotContains(t, store.Allowlist(), "renamed")
		require.False(t, store.CanAccessDatabaseForRoles([]string{"renamed"}, "a"))
		_, err := system.GetNode(t.Context(), roleDbAccessPrefix+"renamed")
		require.ErrorIs(t, err, storage.ErrNotFound)
	}
}

func TestPreparedGrantRetryPreservesRevocation(t *testing.T) {
	ctx := t.Context()
	system := newSystemEngine(t)
	store, privileges := loadedAllowlist(t, system), NewPrivilegesStore(system)
	roles := []string{"tenant"}
	require.NoError(t, NewRoleStore(system).CreateRoleWithStores(ctx, roles[0], nil, RoleMutationStores{Allowlist: store}))
	require.NoError(t, store.GrantPreparedDatabase(ctx, privileges, roles, "reports", "import-1"))
	require.True(t, store.CanAccessDatabaseForRoles(roles, "reports"))
	require.True(t, privileges.Resolve(roles, "reports").Write)

	// The grant committed, but the catalog acknowledgement did not. An admin
	// changes both records before the publication is retried after restart.
	require.NoError(t, store.SaveRoleDatabases(ctx, roles[0], nil))
	require.NoError(t, privileges.SavePrivilege(ctx, roles[0], "reports", true, false))
	store, privileges = loadedAllowlist(t, system), NewPrivilegesStore(system)
	require.NoError(t, privileges.Load(ctx))
	require.NoError(t, store.GrantPreparedDatabase(ctx, privileges, roles, "reports", "import-1"))
	require.False(t, store.CanAccessDatabaseForRoles(roles, "reports"))
	require.False(t, privileges.Resolve(roles, "reports").Write)
	require.NoError(t, privileges.Load(ctx))
	require.False(t, privileges.Resolve(roles, "reports").Write)
	require.False(t, loadedAllowlist(t, system).CanAccessDatabaseForRoles(roles, "reports"))
	require.NoError(t, store.GrantPreparedDatabase(ctx, privileges, roles, "reports", "import-2"))
	require.True(t, store.CanAccessDatabaseForRoles(roles, "reports"))
	require.True(t, privileges.Resolve(roles, "reports").Write)
}

func TestNewDatabaseIsAddedToListsOnly(t *testing.T) {
	system := newSystemEngine(t)
	roles, store := NewRoleStore(system), loadedAllowlist(t, system)
	stores := RoleMutationStores{Allowlist: store}
	require.NoError(t, roles.CreateRoleWithStores(t.Context(), "listed", []string{"a"}, stores))
	require.NoError(t, roles.CreateRoleWithStores(t.Context(), "none", nil, stores))
	for range 2 {
		require.NoError(t, store.AddDatabase(t.Context(), []string{"admin", "Listed", "none"}, "new"))
	}
	for _, reader := range []*AllowlistStore{store, loadedAllowlist(t, system)} {
		require.Equal(t, []string{AllDatabases}, reader.Allowlist()["admin"])
		require.Equal(t, []string{"a", "new"}, reader.Allowlist()["listed"])
		require.Equal(t, []string{"new"}, reader.Allowlist()["none"])
	}
	// A database may be called "*"; adding it must not become "all databases".
	before := storedNodes(t, system)
	require.ErrorIs(t, store.AddDatabase(t.Context(), []string{"admin", "none"}, AllDatabases), ErrInvalidDatabaseList)
	require.NoError(t, store.AddDatabase(t.Context(), []string{"admin"}, AllDatabases), "it opens every database already")
	require.ErrorIs(t, store.AddDatabase(t.Context(), []string{"admin", "missing"}, "new2"), ErrRoleNotFound)
	require.Equal(t, before, storedNodes(t, system))
}

// Databases created at the same time, and a list saved between them, all
// remain: the stored list is read and written back in one ordered change.
func TestSimultaneousChangesOfOneListAllRemain(t *testing.T) {
	system := newSystemEngine(t)
	roles, store := NewRoleStore(system), loadedAllowlist(t, system)
	require.NoError(t, roles.CreateRoleWithStores(t.Context(), "tenant", nil, RoleMutationStores{Allowlist: store}))
	want := []string{}
	var added sync.WaitGroup
	failures := make(chan error, 16)
	for i := range 16 {
		database := fmt.Sprintf("d%d", i)
		want = append(want, database)
		added.Go(func() { failures <- store.AddDatabase(context.Background(), []string{"tenant"}, database) })
	}
	added.Wait()
	for range 16 {
		require.NoError(t, <-failures)
	}
	require.ElementsMatch(t, want, store.Allowlist()["tenant"])
	require.ElementsMatch(t, want, loadedAllowlist(t, system).Allowlist()["tenant"])
}

func TestAccessCheckDoesNotAllocate(t *testing.T) {
	system := newSystemEngine(t)
	store := loadedAllowlist(t, system)
	require.NoError(t, store.SaveRoleDatabases(t.Context(), "viewer", []string{"a", "b"}))
	roles, scratch := []string{"viewer", "admin"}, make([]string, 0, 2)
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_ = store.CanAccessDatabaseForRoles(roles, "c")
		_ = store.AllowedRoles(roles, "b", scratch[:0])
	}))
}
