// Package auth: per-database read/write privileges (Phase 4 RBAC).
//
// Privileges are stored in the system database as _DbPrivilege nodes.
// ResolveDatabaseAccess resolves read/write from the matrix within the roles' global
// entitlements; when no entry exists, from the entitlements alone.
// See docs/plans/per-database-rbac-neo4j-style.md §4.4.

package auth

import (
	"context"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	dbPrivLabel   = "_DbPrivilege"
	dbPrivSystems = "_System"
	dbPrivPrefix  = "db_priv:"
)

// DbPrivilege holds read/write for one (role, database).
type DbPrivilege struct {
	Read  bool
	Write bool
}

// PrivilegesStore persists and resolves per (role, database) read/write.
type PrivilegesStore struct {
	storage storage.Engine
	mu      sync.RWMutex
	// role -> dbName -> { Read, Write }
	matrix map[string]map[string]DbPrivilege

	// writes orders this store's mutations, their storage I/O included
	// (recordWriteOrder); mu is held only to read or publish the cache, so
	// a request's permission check never waits for a write of the store.
	writes recordWriteOrder

	// records says whether the cache is current; every reader asks it first.
	records recordCopy
}

// NewPrivilegesStore creates a store that reads/writes _DbPrivilege nodes.
func NewPrivilegesStore(systemStorage storage.Engine) *PrivilegesStore {
	return &PrivilegesStore{storage: systemStorage, matrix: make(map[string]map[string]DbPrivilege)}
}

// Load reads all _DbPrivilege nodes from storage into memory.
func (p *PrivilegesStore) Load(ctx context.Context) error {
	if err := p.writes.lock(ctx); err != nil {
		return err
	}
	defer p.writes.unlock()
	return p.readRecords(ctx)
}

func (p *PrivilegesStore) readRecords(ctx context.Context) error {
	m := make(map[string]map[string]DbPrivilege)
	err := p.storage.StreamNodesWithOptions(ctx, storage.StreamNodesOptions{Prefix: dbPrivPrefix}, func(n *storage.Node) error {
		for _, l := range n.Labels {
			if l == dbPrivLabel {
				role, dbName := roleDbFromNodeID(string(n.ID))
				if role == "" || dbName == "" {
					return nil
				}
				priv := privFromProperties(n.Properties)
				if m[role] == nil {
					m[role] = make(map[string]DbPrivilege)
				}
				m[role][dbName] = priv
				break
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.matrix = m
	p.mu.Unlock()
	return nil
}

// Granted is the read and write the privileges matrix records for roles on
// database, the union of their entries, and whether any of the roles has an
// entry there. A nil store records none. While the matrix can't be read, every
// role has an entry that grants nothing.
func (p *PrivilegesStore) Granted(roles []string, database string) (ResolvedAccess, bool) {
	if p == nil {
		return ResolvedAccess{}, false
	}
	if !p.records.current() {
		return ResolvedAccess{}, true
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	var access ResolvedAccess
	found := false
	for _, role := range roles {
		if priv, ok := p.matrix[NormalizeRoleName(role)][database]; ok {
			found = true
			access.Read = access.Read || priv.Read
			access.Write = access.Write || priv.Write
		}
	}
	return access, found
}

// Resolve preserves the legacy database-access contract: explicit matrix grants
// win, otherwise built-in role permissions supply the defaults. For example,
// store.Resolve([]string{"viewer"}, "reports") returns that role's matrix grant
// when present, even if it differs from the role's global entitlements.
//
// Deprecated: production authorization should use ResolveDatabaseAccess with
// the stored entitlement policy; Resolve intentionally retains legacy semantics.
func (p *PrivilegesStore) Resolve(principalRoles []string, dbName string) ResolvedAccess {
	if granted, found := p.Granted(principalRoles, dbName); found {
		return granted
	}
	var access ResolvedAccess
	for _, permission := range PermissionsForRoles(principalRoles, nil) {
		switch permission {
		case string(PermRead):
			access.Read = true
		case string(PermWrite), string(PermAdmin):
			access.Write = true
		}
	}
	return access
}

// ResolveDatabaseAccess unions each role's effective access. A database
// entry narrows only that role's read and write entitlements. For example,
// adding a read-only feed role does not revoke an editor's existing writes.
func ResolveDatabaseAccess(roles []string, database string, privileges *PrivilegesStore, entitlements *RoleEntitlementsStore) ResolvedAccess {
	return resolveRoleAccess(roles, database, privileges, entitlements, true)
}

// DatabaseReadAllowed uses the same per-role decision and stops on the first read grant.
func DatabaseReadAllowed(roles []string, database string, privileges *PrivilegesStore, entitlements *RoleEntitlementsStore) bool {
	return resolveRoleAccess(roles, database, privileges, entitlements, false).Read
}

func resolveRoleAccess(roles []string, database string, privileges *PrivilegesStore, entitlements *RoleEntitlementsStore, wantWrite bool) ResolvedAccess {
	if entitlements != nil {
		if !entitlements.records.current() {
			return ResolvedAccess{}
		}
		entitlements.mu.RLock()
		defer entitlements.mu.RUnlock()
	}
	if privileges != nil {
		if !privileges.records.current() {
			return ResolvedAccess{}
		}
		privileges.mu.RLock()
		defer privileges.mu.RUnlock()
	}
	var access ResolvedAccess
	for _, role := range roles {
		ids, builtin := effectiveRoleEntitlements(role, entitlements)
		if !roleAllows(ids, builtin, string(PermRead)) {
			continue
		}
		var grant DbPrivilege
		var found bool
		if privileges != nil {
			grant, found = privileges.matrix[NormalizeRoleName(role)][database]
		}
		access.Read = access.Read || !found || grant.Read
		if wantWrite && !access.Write && (!found || grant.Write) {
			access.Write = roleAllows(ids, builtin, string(PermWrite))
		}
		if access.Read && (!wantWrite || access.Write) {
			break
		}
	}
	return access
}

// Matrix returns a copy of the full matrix for GET API.
func (p *PrivilegesStore) Matrix() []struct {
	Role     string `json:"role"`
	Database string `json:"database"`
	Read     bool   `json:"read"`
	Write    bool   `json:"write"`
} {
	if !p.records.current() {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []struct {
		Role     string `json:"role"`
		Database string `json:"database"`
		Read     bool   `json:"read"`
		Write    bool   `json:"write"`
	}
	for role, perDb := range p.matrix {
		for dbName, priv := range perDb {
			out = append(out, struct {
				Role     string `json:"role"`
				Database string `json:"database"`
				Read     bool   `json:"read"`
				Write    bool   `json:"write"`
			}{Role: role, Database: dbName, Read: priv.Read, Write: priv.Write})
		}
	}
	return out
}

// SavePrivilege persists one (role, database, read, write) and refreshes
// in-memory, through the role-record owner (WithRoleRecords). The role must
// exist (ErrRoleNotFound).
func (p *PrivilegesStore) SavePrivilege(ctx context.Context, role, dbName string, read, write bool) error {
	role = NormalizeRoleName(role)
	if err := p.writes.lock(ctx); err != nil {
		return err
	}
	defer p.writes.unlock()
	if err := WithRoleRecords(ctx, p.storage, []string{role}, func(view storage.Engine) error {
		return putDbPrivilege(ctx, view, role, dbName, read, write)
	}); err != nil {
		return err
	}
	p.publishPrivilege(role, dbName, read, write)
	return nil
}

func (p *PrivilegesStore) publishPrivilege(role, dbName string, read, write bool) {
	p.mu.Lock()
	if p.matrix[role] == nil {
		p.matrix[role] = make(map[string]DbPrivilege)
	}
	p.matrix[role][dbName] = DbPrivilege{Read: read, Write: write}
	p.mu.Unlock()
	p.records.published()
}

// putDbPrivilege stores one database privilege record in view under ctx.
func putDbPrivilege(ctx context.Context, view storage.Engine, role, dbName string, read, write bool) error {
	return putRoleRecord(ctx, view, &storage.Node{
		ID:     storage.NodeID(dbPrivPrefix + role + ":" + dbName),
		Labels: []string{dbPrivLabel, dbPrivSystems},
		Properties: map[string]any{
			"role":     role,
			"database": dbName,
			"read":     read,
			"write":    write,
		},
	}, false)
}

// PutMatrix replaces the stored matrix with the given list (for PUT
// /auth/access/privileges): it deletes every _DbPrivilege node and creates
// one per entry, in one transaction through the role-record owner, so the
// matrix changes entirely or not at all, and every entry's role must exist.
func (p *PrivilegesStore) PutMatrix(ctx context.Context, entries []struct {
	Role     string `json:"role"`
	Database string `json:"database"`
	Read     bool   `json:"read"`
	Write    bool   `json:"write"`
}) error {
	roles := make([]string, 0, len(entries))
	for _, e := range entries {
		roles = append(roles, e.Role)
	}
	if err := p.writes.lock(ctx); err != nil {
		return err
	}
	defer p.writes.unlock()
	matrix := make(map[string]map[string]DbPrivilege)
	err := WithRoleRecords(ctx, p.storage, roles, func(view storage.Engine) error {
		nodes, err := view.GetNodesByLabel(ctx, dbPrivLabel)
		if err != nil {
			return err
		}
		for _, node := range nodes {
			role, database := roleDbFromNodeID(string(node.ID))
			if role == "" || database == "" {
				continue
			}
			if err := view.DeleteNode(ctx, node.ID); err != nil {
				return err
			}
		}
		for _, e := range entries {
			role := NormalizeRoleName(e.Role)
			if err := putDbPrivilege(ctx, view, role, e.Database, e.Read, e.Write); err != nil {
				return err
			}
			if matrix[role] == nil {
				matrix[role] = make(map[string]DbPrivilege)
			}
			matrix[role][e.Database] = DbPrivilege{Read: e.Read, Write: e.Write}
		}
		return nil
	})
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.matrix = matrix
	p.mu.Unlock()
	p.records.published()
	return nil
}

func roleDbFromNodeID(id string) (role, dbName string) {
	if !strings.HasPrefix(id, dbPrivPrefix) {
		return "", ""
	}
	rest := id[len(dbPrivPrefix):]
	idx := strings.Index(rest, ":")
	if idx < 0 {
		return "", ""
	}
	return rest[:idx], rest[idx+1:]
}

func privFromProperties(prop map[string]any) DbPrivilege {
	var read, write bool
	if v, ok := prop["read"].(bool); ok {
		read = v
	}
	if v, ok := prop["write"].(bool); ok {
		write = v
	}
	// Support JSON-unmarshalled bool from string storage
	if v, ok := prop["read"].(float64); ok {
		read = v != 0
	}
	if v, ok := prop["write"].(float64); ok {
		write = v != 0
	}
	return DbPrivilege{Read: read, Write: write}
}
