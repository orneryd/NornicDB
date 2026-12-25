// Package auth: user-defined roles storage (system DB).
//
// User-defined roles are stored as _Role nodes. Built-in roles (admin, editor, viewer)
// are not stored but appear in the full role list. See docs/plans/per-database-rbac-neo4j-style.md §4.2.

package auth

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	roleLabel   = "_Role"
	roleSystems = "_System"
	rolePrefix  = "role:"
)

// RoleStore persists user-defined role names in the system database.
type RoleStore struct {
	storage storage.Engine
	mu      sync.RWMutex
	roles   map[string]struct{} // user-defined role names (set)

	// writes orders this store's mutations, their storage I/O included
	// (recordWriteOrder); mu is held only to read or publish the cache, so
	// a request's permission check never waits for a write of the store.
	writes recordWriteOrder

	// records says whether the cache is current; every reader asks it first.
	records recordCopy
}

// NewRoleStore creates a store that reads/writes _Role nodes in the given system storage.
func NewRoleStore(systemStorage storage.Engine) *RoleStore {
	return &RoleStore{storage: systemStorage, roles: make(map[string]struct{})}
}

// Load reads all _Role nodes from storage into memory.
func (r *RoleStore) Load(ctx context.Context) error { return r.readRecords(ctx) }

func (r *RoleStore) readRecords(ctx context.Context) error {
	m := make(map[string]struct{})
	err := r.storage.StreamNodesWithOptions(ctx, storage.StreamNodesOptions{Prefix: rolePrefix}, func(n *storage.Node) error {
		for _, l := range n.Labels {
			if l == roleLabel {
				name := roleNameFromNodeID(string(n.ID))
				if name != "" {
					m[name] = struct{}{}
				}
				break
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.roles = m
	r.mu.Unlock()
	return nil
}

// IsBuiltin returns true if the role name is a built-in (admin, editor, viewer).
func IsBuiltinRole(name string) bool {
	n := NormalizeRoleName(name)
	for _, b := range builtinRoleNames {
		if b == n {
			return true
		}
	}
	return false
}

// CreateRole creates a user-defined role that opens no database until its list
// is set. Fails if name is built-in or already exists. Servers use
// CreateRoleWithStores to publish their loaded allowlist after commit.
func (r *RoleStore) CreateRole(ctx context.Context, name string) error {
	return r.CreateRoleWithStores(ctx, name, nil, RoleMutationStores{})
}

// CreateRoleWithStores creates a user-defined role together with its list of
// databases (AllDatabases alone, names, or empty for none) in one system-store
// transaction, so the role never exists without its list. The loaded allowlist
// in stores changes only after commit.
func (r *RoleStore) CreateRoleWithStores(ctx context.Context, name string, databases []string, stores RoleMutationStores) error {
	if err := validateDatabaseList(databases); err != nil {
		return err
	}
	name = NormalizeRoleName(name)
	if name == "" {
		return ErrInvalidRoleName
	}
	if IsBuiltinRole(name) {
		return ErrRoleExists
	}
	unlock, err := r.lockCreation(ctx, stores.Allowlist)
	if err != nil {
		return err
	}
	defer unlock()
	if r.Exists(name) {
		return ErrRoleExists
	}
	if err := prepareRoleCreation(ctx, r.storage, name); err != nil {
		return err
	}
	// The creation of a role is replicated, so it commits through the journal
	// or replication owner.
	if err := withFineGrainedStoreTransaction(ctx, r.storage, func(view storage.Engine) error {
		if _, err := view.CreateNode(ctx, roleNode(name)); err != nil {
			return err
		}
		_, err := view.CreateNode(ctx, roleDatabasesNode(name, databases))
		return err
	}); err != nil {
		return err
	}
	r.publishCreated(name, databases, stores.Allowlist)
	return nil
}

// lockCreation orders a role's creation with the other changes of roles and,
// when the caller has a loaded allowlist, of lists: in changeRole's order.
func (r *RoleStore) lockCreation(ctx context.Context, allowlist *AllowlistStore) (unlock func(), err error) {
	if err := r.writes.lock(ctx); err != nil {
		return nil, err
	}
	if allowlist == nil {
		return r.writes.unlock, nil
	}
	if err := allowlist.writes.lock(ctx); err != nil {
		r.writes.unlock()
		return nil, err
	}
	return func() {
		allowlist.writes.unlock()
		r.writes.unlock()
	}, nil
}

// publishCreated puts a committed new role and its list into the caches.
func (r *RoleStore) publishCreated(name string, databases []string, allowlist *AllowlistStore) {
	if allowlist != nil {
		allowlist.publish(map[string][]string{name: databases})
	}
	r.mu.Lock()
	r.roles[name] = struct{}{}
	r.mu.Unlock()
	r.records.published()
}

func roleNode(name string) *storage.Node {
	return &storage.Node{
		ID:         storage.NodeID(rolePrefix + name),
		Labels:     []string{roleLabel, roleSystems},
		Properties: map[string]any{"name": name},
	}
}

// DeleteRole removes the role, its grants and stored user assignments atomically.
// Servers use DeleteRoleWithStores to publish their loaded caches after commit.
func (r *RoleStore) DeleteRole(ctx context.Context, name string) error {
	return r.DeleteRoleWithStores(ctx, name, RoleMutationStores{})
}

// RenameRole moves the role and all its stored grants and assignments atomically.
// Servers use RenameRoleWithStores to publish their loaded caches after commit.
func (r *RoleStore) RenameRole(ctx context.Context, oldName, newName string) error {
	return r.RenameRoleWithStores(ctx, oldName, newName, RoleMutationStores{})
}

// Exists returns true if the role exists (built-in or user-defined).
func (r *RoleStore) Exists(name string) bool {
	name = NormalizeRoleName(name)
	if IsBuiltinRole(name) {
		return true
	}
	if !r.records.current() {
		return false
	}
	r.mu.RLock()
	_, ok := r.roles[name]
	r.mu.RUnlock()
	return ok
}

func roleNameFromNodeID(id string) string {
	if strings.HasPrefix(id, rolePrefix) {
		return id[len(rolePrefix):]
	}
	return ""
}

// Role store errors.
var (
	ErrInvalidRoleName         = errors.New("invalid role name")
	ErrRoleExists              = errors.New("role already exists")
	ErrRoleNotFound            = errors.New("role not found")
	ErrCannotDeleteBuiltinRole = errors.New("cannot delete or rename built-in role")
)

// LockRoleForGrant reads and writes the role record in the grant transaction.
// Role deletion writes that same record, so their commits serialize: neither
// can commit from a snapshot that missed the other's role or grant changes.
func (r *RoleStore) LockRoleForGrant(ctx context.Context, name string) (bool, error) {
	name = NormalizeRoleName(name)
	if IsBuiltinRole(name) {
		return true, nil
	}
	node, err := storedRole(ctx, r.storage, name)
	if node == nil {
		return false, err
	}
	// The role record is written back exactly as read, so the read
	// image is both the immutable Before and the After.
	return true, r.storage.UpdateNode(ctx, storage.NodeUpdateRequest{Before: node, After: node})
}

// storedRole reads a user-defined role's record by its normalized name; nil
// when the role doesn't exist.
func storedRole(ctx context.Context, system storage.Engine, name string) (*storage.Node, error) {
	node, err := system.GetNode(ctx, storage.NodeID(rolePrefix+name))
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil || !slices.Contains(node.Labels, roleLabel) {
		return nil, err
	}
	return node, nil
}
