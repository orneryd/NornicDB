// Package auth: which databases a role opens (its list), stored in the system
// database, and the DatabaseAccessMode built from it.
//
// This file is the one owner of what a role's list means. In memory and on the
// interface a list is AllDatabases alone (every database, also those created
// later), names (exactly these databases), or empty (no database). A role
// without a list, or with one that can't be read, opens no database.
// See docs/security/per-database-rbac.md.

package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/internal/collection"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	roleDbAccessLabel   = "_RoleDbAccess"
	roleDbAccessPrefix  = "role_db_access:"
	roleDbAccessSystems = "_System"
)

// AllDatabases as the only entry of a role's list opens every database, also
// one created later. It is the one spelling of "all": an empty list opens none.
const AllDatabases = "*"

// The stored form of a list. Versions up to v1.5.5 know only
// databasesProperty: a JSON list in which an empty list means every database
// and every other entry is compared with the database's name. A record written
// here says the same to them: "all" is an empty list beside
// allDatabasesProperty, and "no database" is a list with one entry that no
// database can have as its name (':' separates the database from the entity in
// stored identifiers). A record without allDatabasesProperty was written by
// one of those versions.
const (
	databasesProperty    = "databases"
	allDatabasesProperty = "all_databases"
	noDatabase           = ":none:"
)

// The mark that every role's list in this store is written down
// (makeDatabaseAccessExplicit). Its ID is outside roleDbAccessPrefix, so
// earlier versions don't take it for a role.
const (
	explicitAccessID    = storage.NodeID("role_db_access_explicit")
	explicitAccessLabel = "_RoleDbAccessExplicit"
)

// ErrInvalidDatabaseList refuses a list that names AllDatabases beside other
// databases.
var ErrInvalidDatabaseList = errors.New(`"*" stands for all databases and must be the only entry of the list`)

// Built-in role names (same as Role constants).
var builtinRoleNames = []string{string(RoleAdmin), string(RoleEditor), string(RoleViewer)}

// opensDatabase is the one decision whether a role's list opens a database.
func opensDatabase(databases []string, name string) bool {
	return opensAllDatabases(databases) || slices.Contains(databases, name)
}

func opensAllDatabases(databases []string) bool {
	return len(databases) == 1 && databases[0] == AllDatabases
}

func validateDatabaseList(databases []string) error {
	if len(databases) > 1 && slices.Contains(databases, AllDatabases) {
		return ErrInvalidDatabaseList
	}
	return nil
}

// roleDatabasesNode is the stored record of a role's list.
func roleDatabasesNode(role string, databases []string) *storage.Node {
	all := opensAllDatabases(databases)
	if all {
		databases = []string{}
	} else if len(databases) == 0 {
		databases = []string{noDatabase}
	}
	databasesJSON, _ := json.Marshal(databases)
	return &storage.Node{
		ID:     storage.NodeID(roleDbAccessPrefix + role),
		Labels: []string{roleDbAccessLabel, roleDbAccessSystems},
		Properties: map[string]any{
			"role":               role,
			databasesProperty:    string(databasesJSON),
			allDatabasesProperty: all,
		},
	}
}

// databasesFromProperties reads a stored record. impliedAll reports a record
// of an earlier version whose empty list meant every database there; what it
// means here depends on the store's mark (readRoleDatabases). lost reports one
// that names a database called "*", which no list can name any more. An error
// means that the record can't be read.
func databasesFromProperties(properties map[string]any) (databases []string, impliedAll, lost bool, err error) {
	text, ok := properties[databasesProperty].(string)
	if !ok {
		return nil, false, false, fmt.Errorf("property %q is missing or not a string", databasesProperty)
	}
	if err := json.Unmarshal([]byte(text), &databases); err != nil {
		return nil, false, false, fmt.Errorf("property %q: %w", databasesProperty, err)
	}
	flag, explicit := properties[allDatabasesProperty]
	all, ok := flag.(bool)
	if explicit && !ok || all && len(databases) != 0 {
		return nil, false, false, fmt.Errorf("property %q does not fit the list", allDatabasesProperty)
	}
	if all {
		return []string{AllDatabases}, false, false, nil
	}
	impliedAll = !explicit && len(databases) == 0
	lost = !explicit && slices.Contains(databases, AllDatabases)
	// To an earlier version "*" was the name of a database like any other. It
	// must not become "all" by being read here.
	return slices.DeleteFunc(databases, func(name string) bool { return name == noDatabase || name == AllDatabases }), impliedAll, lost, nil
}

// ClosedRole is a role that opens no database although nobody decided so: its
// list is missing or unreadable.
type ClosedRole struct {
	Role   string
	Reason string
}

// Reasons of a ClosedRole.
const (
	ClosedRoleWithoutList    = "it has no stored list of databases"
	ClosedRoleUnreadableList = "its stored list of databases cannot be read"
	ClosedRoleEarlierVersion = "an earlier version stored an empty list for it after this store was updated"
)

// roleDatabases is what a system store says about the lists of all roles.
type roleDatabases struct {
	lists   map[string][]string
	implied []string     // roles that open every database without a record that says so
	lost    []string     // roles whose list of an earlier version names a database called "*"
	closed  []ClosedRole // roles to report to the administrator
}

// readRoleDatabases reads every role's list. In a store without the mark a
// missing record and an empty list keep the meaning they had for the version
// that wrote it, every database; with the mark they open none.
func readRoleDatabases(ctx context.Context, system storage.Engine) (roleDatabases, error) {
	state := roleDatabases{lists: make(map[string][]string)}
	explicit, err := databaseAccessExplicit(ctx, system)
	if err != nil {
		return state, err
	}
	unsettled := func(role, reason string) {
		if explicit {
			state.closed = append(state.closed, ClosedRole{Role: role, Reason: reason})
			return
		}
		state.lists[role] = []string{AllDatabases}
		state.implied = append(state.implied, role)
	}
	err = system.StreamNodesWithOptions(ctx, storage.StreamNodesOptions{Prefix: roleDbAccessPrefix}, func(n *storage.Node) error {
		role := roleFromNodeID(string(n.ID))
		if role == "" || !slices.Contains(n.Labels, roleDbAccessLabel) {
			return nil
		}
		databases, impliedAll, lost, err := databasesFromProperties(n.Properties)
		state.lists[role] = databases
		if lost {
			state.lost = append(state.lost, role)
		}
		if err != nil {
			state.closed = append(state.closed, ClosedRole{Role: role, Reason: ClosedRoleUnreadableList})
		} else if impliedAll {
			unsettled(role, ClosedRoleEarlierVersion)
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	names, err := storedRoleNames(ctx, system)
	if err != nil {
		return state, err
	}
	for _, role := range names {
		if _, listed := state.lists[role]; !listed {
			unsettled(role, ClosedRoleWithoutList)
		}
	}
	return state, nil
}

// storedRoleNames are the built-in roles, the created ones, and names that
// have entitlements without a role record: before roles had to exist to get
// entitlements, such a name worked as a role for the users who carried it.
func storedRoleNames(ctx context.Context, system storage.Engine) ([]string, error) {
	roles, entitlements := NewRoleStore(system), NewRoleEntitlementsStore(system)
	if err := roles.Load(ctx); err != nil {
		return nil, err
	}
	if err := entitlements.Load(ctx); err != nil {
		return nil, err
	}
	names := slices.Concat(builtinRoleNames, collection.SortedKeys(roles.roles), collection.SortedKeys(entitlements.entitlements))
	slices.Sort(names)
	return slices.Compact(names), nil
}

func databaseAccessExplicit(ctx context.Context, system storage.Engine) (bool, error) {
	_, err := system.GetNode(ctx, explicitAccessID)
	if errors.Is(err, storage.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// AccessUpdate is what the one update of a store of an earlier version did.
type AccessUpdate struct {
	// OpensAll are the roles for which it wrote that they open all databases.
	OpensAll []string
	// LostDatabase are the roles whose list names a database that is really
	// called "*". No list can name it any more, so they lose that one database.
	LostDatabase []string
}

// makeDatabaseAccessExplicit gives every role that opens all databases without
// saying so the record that says it, and sets the store's mark, in the
// caller's transaction. A store with the mark is left alone.
func makeDatabaseAccessExplicit(ctx context.Context, view storage.Engine) (AccessUpdate, error) {
	if explicit, err := databaseAccessExplicit(ctx, view); err != nil || explicit {
		return AccessUpdate{}, err
	}
	state, err := readRoleDatabases(ctx, view)
	if err != nil {
		return AccessUpdate{}, err
	}
	for _, role := range state.implied {
		if err := putRoleRecord(ctx, view, roleDatabasesNode(role, []string{AllDatabases}), false); err != nil {
			return AccessUpdate{}, err
		}
	}
	_, err = view.CreateNode(ctx, &storage.Node{
		ID:         explicitAccessID,
		Labels:     []string{explicitAccessLabel, roleDbAccessSystems},
		Properties: map[string]any{"explicit": true},
	})
	return AccessUpdate{OpensAll: state.implied, LostDatabase: state.lost}, err
}

// prepareRoleCreation is the part of a role's creation that concerns this
// server's own store: it updates a store of an earlier version, and removes a
// list that a role of this name left behind. What remains to be replicated is
// two new records, the role and its list. Changes of lists are not replicated,
// so a standby may lack a record that this server has, and it can't apply an
// update of a record it lacks.
func prepareRoleCreation(ctx context.Context, system storage.Engine, name string) error {
	return WithStoreTransaction(ctx, system, func(view storage.Engine) error {
		if role, err := storedRole(ctx, view, name); err != nil || role != nil {
			return err // the creation refuses a role that exists
		}
		if _, err := makeDatabaseAccessExplicit(ctx, view); err != nil {
			return err
		}
		err := view.DeleteNode(ctx, storage.NodeID(roleDbAccessPrefix+name))
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		}
		return err
	})
}

// storedRoleDatabases reads one role's list from an updated store in the
// caller's transaction. A missing or unreadable list opens nothing.
func storedRoleDatabases(ctx context.Context, view storage.Engine, role string) ([]string, error) {
	node, err := view.GetNode(ctx, storage.NodeID(roleDbAccessPrefix+role))
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	databases, _, _, err := databasesFromProperties(node.Properties)
	if err != nil {
		return nil, nil
	}
	return databases, nil
}

// AllowlistStore loads and saves the roles' lists in the system database.
type AllowlistStore struct {
	storage storage.Engine
	mu      sync.RWMutex
	// role → its list (AllDatabases, names, or empty for none)
	allowlist map[string][]string
	closed    []ClosedRole

	// writes orders this store's mutations, their storage I/O included
	// (recordWriteOrder); mu is held only to read or publish the cache, so
	// a request's permission check never waits for a write of the store.
	writes recordWriteOrder

	// records says whether the cache is current; every reader asks it first.
	records recordCopy
}

// NewAllowlistStore creates a store that reads/writes allowlist to the given system storage.
// Until Load it knows no list, so no role opens a database.
func NewAllowlistStore(systemStorage storage.Engine) *AllowlistStore {
	return &AllowlistStore{storage: systemStorage, allowlist: make(map[string][]string)}
}

// Load reads the full allowlist from storage into memory. Call at startup and
// after the store was replaced. It writes nothing: a store that has not been
// updated yet is read with the meaning it had for the version that wrote it.
func (a *AllowlistStore) Load(ctx context.Context) error {
	if err := a.writes.lock(ctx); err != nil {
		return err
	}
	defer a.writes.unlock()
	return a.readRecords(ctx)
}

func (a *AllowlistStore) readRecords(ctx context.Context) error {
	state, err := readRoleDatabases(ctx, a.storage)
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.allowlist, a.closed = state.lists, state.closed
	a.mu.Unlock()
	return nil
}

// ClosedRoles returns the roles that open no database because Load found their
// list missing or unreadable, for the administrator's log.
func (a *AllowlistStore) ClosedRoles() []ClosedRole {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return slices.Clone(a.closed)
}

// WriteExplicitAccess updates a store of an earlier version once: every role
// that opens all databases there because it has no list or an empty one gets
// the record that says so, and the built-in roles of a new store get theirs.
// The records and the mark that this was done are one transaction. Every server
// of a cluster does this for its own store, as lists are not replicated.
// Load has already given the roles the same access,
// so a failure here changes nobody's; the next change of a list, or the next
// start, writes it.
func (a *AllowlistStore) WriteExplicitAccess(ctx context.Context) (AccessUpdate, error) {
	if err := a.writes.lock(ctx); err != nil {
		return AccessUpdate{}, err
	}
	defer a.writes.unlock()
	if explicit, err := databaseAccessExplicit(ctx, a.storage); err != nil || explicit {
		return AccessUpdate{}, err
	}
	var update AccessUpdate
	err := WithStoreTransaction(ctx, a.storage, func(view storage.Engine) (err error) {
		update, err = makeDatabaseAccessExplicit(ctx, view)
		return err
	})
	if err != nil {
		return AccessUpdate{}, err
	}
	lists := make(map[string][]string, len(update.OpensAll))
	for _, role := range update.OpensAll {
		lists[role] = []string{AllDatabases}
	}
	a.publish(lists)
	return update, nil
}

// Refresh reads the lists again if the store has reported a change. Without it
// the readers below do so, and open nothing if it fails.
func (a *AllowlistStore) Refresh(ctx context.Context) error {
	return a.records.refresh(func() error { return a.readRecords(ctx) })
}

// Allowlist returns a copy of the current allowlist (role → its list).
func (a *AllowlistStore) Allowlist() map[string][]string {
	if !a.records.current() {
		return map[string][]string{}
	}
	return collection.ReadSnapshot(&a.mu, func() map[string][]string {
		return collection.CloneSliceValues(a.allowlist)
	})
}

// SaveRoleDatabases persists one role's database list and refreshes the
// in-memory allowlist. The role must exist (ErrRoleNotFound).
func (a *AllowlistStore) SaveRoleDatabases(ctx context.Context, role string, databases []string) error {
	return a.SaveMappings(ctx, map[string][]string{role: databases})
}

// SaveMappings persists a batch in one transaction through the role-record
// owner: every role's list is stored, or none when one fails, names a role
// that doesn't exist or is no valid list (ErrInvalidDatabaseList). The cache
// changes only after commit.
func (a *AllowlistStore) SaveMappings(ctx context.Context, mappings map[string][]string) error {
	roles := make([]string, 0, len(mappings))
	normalized := make(map[string][]string, len(mappings))
	for role, databases := range mappings {
		if err := validateDatabaseList(databases); err != nil {
			return err
		}
		roles = append(roles, role)
		normalized[NormalizeRoleName(role)] = databases
	}
	return a.changeLists(ctx, roles, func(view storage.Engine) (map[string][]string, error) {
		for role, databases := range normalized {
			if err := putRoleRecord(ctx, view, roleDatabasesNode(role, databases), false); err != nil {
				return nil, err
			}
		}
		return normalized, nil
	})
}

// AddDatabase adds a new database to the lists of roles, which must exist. It
// reads the stored lists and writes them back in one transaction, ordered with
// every other change of a list. A role that opens all databases keeps saying
// so. A database may be called "*"; it can't be listed, because the entry
// would open all databases.
func (a *AllowlistStore) AddDatabase(ctx context.Context, roles []string, database string) error {
	return a.changeLists(ctx, roles, func(view storage.Engine) (map[string][]string, error) {
		return addDatabaseLists(ctx, view, roles, database)
	})
}

func addDatabaseLists(ctx context.Context, view storage.Engine, roles []string, database string) (map[string][]string, error) {
	lists := make(map[string][]string, len(roles))
	for _, role := range roles {
		role = NormalizeRoleName(role)
		databases, err := storedRoleDatabases(ctx, view, role)
		if err != nil {
			return nil, err
		}
		if !opensDatabase(databases, database) {
			if database == AllDatabases {
				return nil, ErrInvalidDatabaseList
			}
			databases = append(databases, database)
			if err := putRoleRecord(ctx, view, roleDatabasesNode(role, databases), false); err != nil {
				return nil, err
			}
		}
		lists[role] = databases
	}
	return lists, nil
}

// changeLists runs one ordered change of the named roles' stored lists and
// publishes the lists it returns after commit. The first change in a store that
// could not be updated at the start updates it in the same transaction.
func (a *AllowlistStore) changeLists(ctx context.Context, roles []string, change func(view storage.Engine) (map[string][]string, error)) error {
	if err := a.writes.lock(ctx); err != nil {
		return err
	}
	defer a.writes.unlock()
	var lists map[string][]string
	if err := WithRoleRecords(ctx, a.storage, roles, func(view storage.Engine) (err error) {
		if _, err := makeDatabaseAccessExplicit(ctx, view); err != nil {
			return err
		}
		lists, err = change(view)
		return err
	}); err != nil {
		return err
	}
	a.publish(lists)
	return nil
}

// publish puts committed lists into the cache. The caller holds writes.
func (a *AllowlistStore) publish(lists map[string][]string) {
	a.mu.Lock()
	for role, databases := range lists {
		a.allowlist[role] = slices.Clone(databases)
	}
	a.mu.Unlock()
	a.records.published()
}

func roleFromNodeID(id string) string {
	if strings.HasPrefix(id, roleDbAccessPrefix) {
		return id[len(roleDbAccessPrefix):]
	}
	return ""
}

// allowlistDBAccessMode implements DatabaseAccessMode from allowlist + principal roles.
type allowlistDBAccessMode struct {
	allowlist map[string][]string // role → its list
	roles     []string            // principal's roles
}

// NewAllowlistDatabaseAccessMode returns a DatabaseAccessMode for the given allowlist and principal roles.
// A role opens the databases its list says: AllDatabases alone every one, names exactly these, an empty or
// missing list none.
// CanAccessDatabase(dbName) is true iff at least one of the principal's roles allows the database.
func NewAllowlistDatabaseAccessMode(allowlist map[string][]string, principalRoles []string) DatabaseAccessMode {
	if allowlist == nil || len(principalRoles) == 0 {
		return DenyAllDatabaseAccessMode
	}
	return &allowlistDBAccessMode{allowlist: allowlist, roles: principalRoles}
}

func (m *allowlistDBAccessMode) CanSeeDatabase(dbName string) bool {
	return m.canAccess(dbName)
}

func (m *allowlistDBAccessMode) CanAccessDatabase(dbName string) bool {
	return m.canAccess(dbName)
}

func (m *allowlistDBAccessMode) canAccess(dbName string) bool {
	return allowlistAllows(m.allowlist, m.roles, dbName)
}

func allowlistAllows(allowlist map[string][]string, roles []string, dbName string) bool {
	for _, role := range roles {
		if allowlistAllowsRole(allowlist, role, dbName) {
			return true
		}
	}
	return false
}

func allowlistAllowsRole(allowlist map[string][]string, role, dbName string) bool {
	return opensDatabase(allowlist[NormalizeRoleName(role)], dbName)
}

// CanAccessDatabaseForRoles checks the current allowlist under its read lock,
// without copying the map or constructing a new access-mode adapter.
func (a *AllowlistStore) CanAccessDatabaseForRoles(roles []string, database string) bool {
	if a == nil || len(roles) == 0 || !a.records.current() {
		return false
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return allowlistAllows(a.allowlist, roles, database)
}

// AllowedRoles returns only the roles whose own allowlist permits database.
// The caller supplies scratch so the usual small role set needs no allocation.
func (a *AllowlistStore) AllowedRoles(roles []string, database string, scratch []string) []string {
	if a == nil || !a.records.current() {
		return scratch
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	for _, role := range roles {
		if allowlistAllowsRole(a.allowlist, role, database) {
			scratch = append(scratch, role)
		}
	}
	return scratch
}
