# Per-Database RBAC and Lockout Recovery

**Per-database access control and how to recover from admin lockout.**

This document describes NornicDB’s per-database role-based access (allowlist and per-DB read/write) and **actions that can lock you out** and **how to fix them**. It is intended for operators and admins who manage Database Access (allowlist and privileges) in the Security / Admin area.

---

## Overview

When authentication is enabled, NornicDB enforces:

1. **Database allowlist** – Which roles can **see** and **access** which databases (HTTP path, Bolt database, Bifrost/Heimdall).
2. **Per-database privileges** – Per (role, database) **read** and **write** (mutations: CREATE, DELETE, SET, MERGE, etc.).

For a full list of entitlements (global permissions and per-database rights) and what each gates, see **[RBAC Entitlements Reference](entitlements.md)**. The server also exposes **GET /auth/entitlements** for UI and tooling.

All of this is stored in the **system database** and loaded at startup. The built-in roles **admin**, **editor**, and **viewer** are always present; they can have allowlist and privilege entries like user-defined roles. A role's list says what it opens: `["*"]` all databases, also those created later; names exactly these databases; `[]` none. A role without a stored list, or with one that can't be read, opens **no database**, and the server logs its name at the start. If no per-DB privilege entry exists for a (role, database), resolution falls back to global role permissions (e.g. editor = read+write, viewer = read-only).

When a new database is created over any protocol (via **CREATE DATABASE** or **CREATE COMPOSITE DATABASE** Cypher), NornicDB automatically grants full access (see, access, read, write) to that database for: (1) the **admin** role, and (2) every role held by the principal who executed the command. So admins always retain access to new databases, and the creator (user or service principal) gets full permissions on the database they created.

- **DatabaseAccessMode not set = no access**
  When authorization is enabled and no allowlist/roles are configured for a principal, the effective mode is **deny all**: the principal cannot see or access any database until an operator configures the allowlist (and optionally per-DB privileges). This matches Neo4j: explicit **GRANT** or roles are required.

---

## Actions That Can Lock You Out

Because admins can edit **any** role (including **admin**), the following can remove your ability to manage the system:

1. **Removing admin from database access**
   Setting the **admin** role’s list to `[]` or to a few databases means no one with only the admin role can access the others (including the system DB). The role and access endpoints (`/auth/roles`, `/auth/access/databases`) need the admin entitlement and no database, so an administrator who can still sign in repairs this with the request in [Restore the admin role's list](#1-restore-the-admin-roles-list).

2. **Revoking the admin role from the only admin user(s)**
   If the only user(s) with the **admin** role have that role removed, no one can reach the admin UI or RBAC APIs (`/auth/roles`, `/auth/access/databases`, `/auth/access/privileges`, user management). All of these require the admin role.

3. **Changing or disabling the default admin without another admin**
   Changing the default admin’s password or disabling the account without ensuring at least one other user has the admin role can leave you with no way to log in as admin.

---

## How to Fix It (Recovery)

### 1. Restore the admin role's list

As long as one user with the `admin` entitlement can sign in, give the role all databases again:

```bash
curl -X PUT http://localhost:7474/auth/access/databases \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"role": "admin", "databases": ["*"]}'
```

An empty list does not help here: since v1.5.6 it means no database.

If nobody can sign in as an administrator, restore the system database from a backup taken when RBAC was still correct. The restored lists and users apply at once, also those of a backup from an earlier version.

A new store gets its lists at the first start: the server stores `["*"]` for **admin**, **editor** and **viewer**. This happens once for each store. Deleting the stored lists later does not bring it back; the roles then open nothing.

### 2. Recovery account

Maintain a **separate recovery admin account** that is:

- Not modified or disabled via the normal Admin UI.
- Created once (e.g. via config or a one-off script) and stored in a secure place.
- Used only for emergency access to restore allowlist and admin role assignments.

Use this account to log in, restore the admin role and database access for normal admins, then avoid using the recovery account for day-to-day changes.

### 3. Direct system database fix

If the server is unreachable or you have filesystem/DB access only, you can fix data **directly in the system database**:

- **Schema (conceptual):**
  - Allowlist: nodes with label `_RoleDbAccess` (or equivalent), e.g. node ID `role_db_access:{roleName}`, with two properties. `databases` is a JSON list as a string, and `all_databases` is a boolean. All databases: `"[]"` and `true`. Named databases: `"[\"a\",\"b\"]"` and `false`. No database: `"[\":none:\"]"` and `false`. A role without a node, or with a node that does not have this form, opens no database.
  - The node `role_db_access_explicit` marks a store whose lists are written down. Leave it in place: without it the next start reads a missing or empty list as *all databases*, as versions up to v1.5.5 did, and stores that.
  - Per-DB privileges: nodes with label `_DbPrivilege`, e.g. node ID `db_priv:{roleName}:{dbName}`, properties `role`, `database`, `read` (bool), `write` (bool).
  - Users and roles: user nodes and role nodes as described in [system database docs](../user-guides/multi-database.md#system-database) and the main RBAC design.

- **Steps (high level):**
  1. Stop the server or ensure no one else is writing to the system DB.
  2. Open the system database with the same tooling NornicDB uses (e.g. Badger/engine).
  3. Restore or insert allowlist entries for **admin** (`databases` `"[]"` with `all_databases` `true` for “all databases”).
  4. Restore or insert per-DB privilege entries if you use them.
  5. Ensure at least one user has the **admin** role (e.g. restore user node `roles` or fix role assignment).
  6. Restart the server so it reloads from the system DB.

Exact property names and node IDs are defined in the codebase (`pkg/auth`: allowlist, privileges, roles). Refer to the implementation and [Per-Database RBAC & Lockout Recovery](per-database-rbac.md) for the single source of truth.

---

## Upgrading to v1.5.6, and Going Back

Until v1.5.5 a role without a list, and a role with an empty one, opened every database, and nothing showed it. Since v1.5.6 "all databases" is a value of its own.

- **First start.** Every role that opened all databases without saying so gets `["*"]` stored, in one transaction together with a mark that this was done. No role gains or loses access. The log names the roles. If the server stops in between, nothing was changed, and the next start does it. The one exception is a role whose stored list is damaged: it used to open everything and now opens nothing; the log names it.
- **A database called `*`.** `*` now stands for all databases, so a list can no longer name a database that is really called `*`. A role whose list named it loses this one database, and the log names the role at the update.
- **Afterwards** a missing or empty list means no database, and no later start changes that.
- **New roles and users.** A role that is created without `databases` opens nothing, and a user without `roles` has no role and opens nothing. Scripts that create them have to name both; see [RBAC](../compliance/rbac.md#create-users).
- **Several servers.** Every server of a cluster updates its own store at its first start. The creation of a role reaches the other servers together with its list. Later changes of a list are not replicated, as before v1.5.6: repeat them on the standby after it has become the primary. A role is created on the primary or leader. A running standby uses a replicated role and its list at once, without a restart.
- **An older backup** is brought up to date when it is restored into a running server, or at the first start of a server on it. After an online restore the server decides by the restored roles, lists, privileges and entitlements at once. If it can't read one of them, the restore answers with an error that names it, and it grants nothing until a later request can read it.
- **An admin page that was open during the upgrade** still sends an empty list for "all databases", which now closes the role. Reload the page after the upgrade.
- **Scripts** that send `"databases": []` to `PUT /auth/access/databases` for "all databases" must send `["*"]`. A request without `databases` is refused.
- **Going back** to an earlier version is possible. It reads the same lists: a role with `["*"]` opens all databases, a role with names these, and a role with `[]` none. What you change there is stored the old way, though, so after returning to v1.5.6 the roles that were created or saved there without names open nothing. The log and `GET /auth/access/databases` show them; set their lists again.

---

## Where This Is Documented in the UI

The Database Access (or Access Control) management screen in the Security / Admin area should link to this document with wording such as: **“Learn what can lock you out and how to recover.”**

---

## See Also

- [Per-database RBAC design](per-database-rbac.md) – Full design, storage layout, and API.
- [RBAC (compliance)](../compliance/rbac.md) – Roles, permissions, and user management.
- [User storage in system DB](../user-guides/multi-database.md#system-database) – Where users and system data live.
