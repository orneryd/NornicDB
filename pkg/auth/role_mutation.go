package auth

import (
	"context"
	"fmt"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// RoleMutationStores are the loaded caches that must follow a role change.
// All supplied stores must use the role store's system database.
type RoleMutationStores struct {
	Allowlist    *AllowlistStore
	Privileges   *PrivilegesStore
	Entitlements *RoleEntitlementsStore
	Users        *Authenticator
	fineGrained  bool
}

// RenameRoleWithUsers retains the caller's loaded allowlist and user caches.
func (r *RoleStore) RenameRoleWithUsers(ctx context.Context, oldName, newName string, allowlist *AllowlistStore, users *Authenticator) error {
	return r.RenameRoleWithStores(ctx, oldName, newName, RoleMutationStores{Allowlist: allowlist, Users: users})
}

// RenameRoleWithStores moves every persisted role record and user assignment in
// one system-store transaction. Loaded caches change only after commit.
func (r *RoleStore) RenameRoleWithStores(ctx context.Context, oldName, newName string, stores RoleMutationStores) error {
	return r.changeRole(ctx, oldName, newName, false, stores)
}

// DeleteRoleWithStores removes every role-owned record and user assignment in
// the same transaction owner as rename, publishing loaded caches after commit.
func (r *RoleStore) DeleteRoleWithStores(ctx context.Context, name string, stores RoleMutationStores) error {
	return r.changeRole(ctx, name, "", true, stores)
}

func (r *RoleStore) changeRole(ctx context.Context, oldName, newName string, remove bool, stores RoleMutationStores) error {
	oldName = NormalizeRoleName(oldName)
	newName = NormalizeRoleName(newName)
	if IsBuiltinRole(oldName) {
		return ErrCannotDeleteBuiltinRole
	}
	if !remove && (IsBuiltinRole(newName) || newName == "") {
		return ErrRoleExists
	}
	// Each store's mutations are ordered by its write lock, taken in this
	// one order, and held across the transaction below; each store's cache
	// lock is taken only to publish after commit, so permission checks and
	// token checks never wait for the transaction.
	allowlist, privileges, entitlements, users := stores.Allowlist, stores.Privileges, stores.Entitlements, stores.Users
	orders := []*recordWriteOrder{&r.writes}
	if allowlist != nil {
		orders = append(orders, &allowlist.writes)
	}
	if privileges != nil {
		orders = append(orders, &privileges.writes)
	}
	if entitlements != nil {
		orders = append(orders, &entitlements.writes)
	}
	for i, order := range orders {
		if err := order.lock(ctx); err != nil {
			for _, held := range orders[:i] {
				held.unlock()
			}
			return err
		}
	}
	defer func() {
		for _, order := range orders {
			order.unlock()
		}
	}()
	var stagedRoles *RoleStore
	var stagedAllowlist *AllowlistStore
	var stagedPrivileges *PrivilegesStore
	var stagedEntitlements *RoleEntitlementsStore
	var stagedUsers map[string]*User
	runStoreTransaction := WithStoreTransaction
	if stores.fineGrained {
		runStoreTransaction = withFineGrainedStoreTransaction
	}
	transaction := func(ctx context.Context) error {
		return runStoreTransaction(ctx, r.storage, func(view storage.Engine) error {
			stagedRoles = NewRoleStore(view)
			if err := stagedRoles.Load(ctx); err != nil {
				return err
			}
			if !stagedRoles.Exists(oldName) {
				return ErrRoleNotFound
			}
			if !remove && stagedRoles.Exists(newName) {
				return ErrRoleExists
			}
			if allowlist != nil && !sameSystemStore(r.storage, allowlist.storage) {
				return storage.ErrCrossNamespaceTransaction
			}
			if privileges != nil && !sameSystemStore(r.storage, privileges.storage) {
				return storage.ErrCrossNamespaceTransaction
			}
			if entitlements != nil && !sameSystemStore(r.storage, entitlements.storage) {
				return storage.ErrCrossNamespaceTransaction
			}
			if users != nil && !sameSystemStore(r.storage, users.storage) {
				return storage.ErrCrossNamespaceTransaction
			}
			records, err := roleOwnedRecords(ctx, view, oldName, newName)
			if err != nil {
				return err
			}
			stagedUsers, err = applyRoleRecords(ctx, view, records, oldName, newName, remove)
			if err != nil {
				return err
			}
			if stores.fineGrained {
				if err := changeFineGrainedRole(ctx, view, oldName, newName, remove); err != nil {
					return err
				}
			}
			delete(stagedRoles.roles, oldName)
			if !remove {
				stagedRoles.roles[newName] = struct{}{}
			}
			if allowlist != nil {
				stagedAllowlist = NewAllowlistStore(view)
				if err := stagedAllowlist.Load(ctx); err != nil {
					return err
				}
			}
			if privileges != nil {
				stagedPrivileges = NewPrivilegesStore(view)
				if err := stagedPrivileges.Load(ctx); err != nil {
					return err
				}
			}
			if entitlements != nil {
				stagedEntitlements = NewRoleEntitlementsStore(view)
				if err := stagedEntitlements.Load(ctx); err != nil {
					return err
				}
			}
			return nil
		})
	}
	var err error
	if users != nil {
		// User records are rewritten here: the transaction runs through the
		// one user-record owner, ordered with every other user-record write
		// and without the Authenticator's lock, which only the user
		// publication below takes.
		err = users.writeUserRecords(ctx, func() (userRecordChange, error) {
			return userRecordChange{persist: transaction, publish: func() {
				for username, user := range stagedUsers {
					var oldRoles []Role
					if old := users.users[username]; old != nil {
						oldRoles = old.Roles
					}
					users.users[username] = user
					users.logAudit(AuditEvent{EventType: "role_change", Username: username, UserID: user.ID, Success: true,
						Details: fmt.Sprintf("roles changed from %v to %v", oldRoles, user.Roles)})
				}
			}}, nil
		})
	} else {
		err = transaction(ctx)
	}
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.roles = stagedRoles.roles
	r.mu.Unlock()
	r.records.published()
	if allowlist != nil {
		allowlist.mu.Lock()
		allowlist.allowlist, allowlist.closed = stagedAllowlist.allowlist, stagedAllowlist.closed
		allowlist.mu.Unlock()
		allowlist.records.published()
	}
	if privileges != nil {
		privileges.mu.Lock()
		privileges.matrix = stagedPrivileges.matrix
		privileges.mu.Unlock()
		privileges.records.published()
	}
	if entitlements != nil {
		entitlements.mu.Lock()
		entitlements.entitlements = stagedEntitlements.entitlements
		entitlements.mu.Unlock()
		entitlements.records.published()
	}
	return nil
}

type roleOwnedRecord struct {
	node            *storage.Node
	replacementID   storage.NodeID
	replacementRole string
	roleProperty    string
	user            *User // assignments share a user record; the user itself is retained
}

// roleOwnedRecords is the single enumerator for deletion and rename. Adding a
// record type here includes it in both operations. The role node is last, so
// its removal and every dependent record change commit together. Every label
// read and the conversion of the nodes it returned run on ctx, the caller's
// lifetime: a canceled role change stops at the storage reader, and one
// canceled after a read returned stops at that label's first node, before any
// record changes.
func roleOwnedRecords(ctx context.Context, view storage.Engine, oldName, newName string) ([]roleOwnedRecord, error) {
	var records []roleOwnedRecord
	for _, label := range []string{procedurePrivilegeLabel, dbPrivLabel, roleDbAccessLabel, roleEntitlementLabel, "_User", roleLabel} {
		nodes, err := view.GetNodesByLabel(ctx, label)
		if err != nil {
			return nil, err
		}
		for _, node := range nodes {
			// This label's rows are only a candidate population: deciding which
			// of them the role owns is this enumerator's own work, so it watches
			// the same caller lifetime instead of classifying rows a canceled
			// caller no longer waits for.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			record := roleOwnedRecord{node: node, replacementRole: newName, roleProperty: "role"}
			switch label {
			case procedurePrivilegeLabel:
				grant, valid := procedurePrivilegeNode(node)
				if !valid || grant.Role != NormalizeRoleName(oldName) {
					continue
				}
				grant.Role = NormalizeRoleName(newName)
				record.replacementID = procedurePrivilegeNodeID(grant)
				record.replacementRole = grant.Role
			case dbPrivLabel:
				role, database := roleDbFromNodeID(string(node.ID))
				if role != oldName || database == "" {
					continue
				}
				record.replacementID = storage.NodeID(dbPrivPrefix + newName + ":" + database)
			case roleDbAccessLabel:
				if roleFromNodeID(string(node.ID)) != oldName {
					continue
				}
				record.replacementID = storage.NodeID(roleDbAccessPrefix + newName)
			case roleEntitlementLabel:
				if roleFromEntitlementNodeID(string(node.ID)) != oldName {
					continue
				}
				record.replacementID = storage.NodeID(roleEntitlementPrefix + newName)
			case "_User":
				user := mapUserRecord(loadUserRecord, nil, node).User
				if node.ID != storage.NodeID("user:"+user.Username) {
					continue
				}
				found := false
				for _, role := range user.Roles {
					if NormalizeRoleName(string(role)) == oldName {
						found = true
						break
					}
				}
				if !found {
					continue
				}
				record.user = user
			case roleLabel:
				if roleNameFromNodeID(string(node.ID)) != oldName {
					continue
				}
				record.replacementID = storage.NodeID(rolePrefix + newName)
				record.roleProperty = "name"
			}
			records = append(records, record)
		}
	}
	return records, nil
}

// applyRoleRecords uses exactly the enumerated records for either operation.
// Rename preserves properties, including immutable grants. Deletion removes
// owned nodes and detaches the role from shared user records.
func applyRoleRecords(ctx context.Context, view storage.Engine, records []roleOwnedRecord, oldName, newName string, remove bool) (map[string]*User, error) {
	changedUsers := make(map[string]*User)
	for _, record := range records {
		if user := record.user; user != nil {
			roles := make([]Role, 0, len(user.Roles))
			for _, role := range user.Roles {
				if NormalizeRoleName(string(role)) == oldName {
					if !remove {
						roles = append(roles, Role(newName))
					}
				} else {
					roles = append(roles, role)
				}
			}
			user.Roles = roles
			user.UpdatedAt = time.Now()
			if err := (&Authenticator{storage: view}).saveUser(ctx, user, view); err != nil {
				return nil, err
			}
			changedUsers[user.Username] = user
			continue
		}
		if !remove {
			if _, err := view.GetNode(ctx, record.replacementID); err != storage.ErrNotFound {
				if err != nil {
					return nil, err
				}
				return nil, ErrRoleExists
			}
			copy := *record.node
			copy.ID = record.replacementID
			copy.Properties = make(map[string]any, len(record.node.Properties))
			for key, value := range record.node.Properties {
				copy.Properties[key] = value
			}
			copy.Properties[record.roleProperty] = record.replacementRole
			if _, err := view.CreateNode(ctx, &copy); err != nil {
				return nil, err
			}
		}
		if err := view.DeleteNode(ctx, record.node.ID); err != nil {
			return nil, err
		}
	}
	return changedUsers, nil
}

func sameSystemStore(a, b storage.Engine) bool {
	if storage.UnwrapEngine(a) != storage.UnwrapEngine(b) {
		return false
	}
	namespace := func(engine storage.Engine) string {
		if scoped, ok := engine.(interface{ Namespace() string }); ok {
			return scoped.Namespace()
		}
		return ""
	}
	return namespace(a) == namespace(b)
}
