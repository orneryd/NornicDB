# Role-Based Access Control (RBAC)

**Define roles, assign entitlements, and control per-database access.**

---

## Overview

NornicDB implements a layered RBAC system:

1. **Roles** — Built-in (admin, editor, viewer) and user-defined custom roles
2. **Global entitlements** — Permissions that apply server-wide (read, write, admin, schema, etc.)
3. **Per-database access** — Control which roles can see and access each database
4. **Per-database privileges** — Fine-grained read/write control per (role, database) pair
5. **JWT authentication** — Stateless token-based auth with password policies and account lockout

---

## Roles

### Built-in Roles

| Role | Entitlements | Description |
|---|---|---|
| `admin` | read, write, create, delete, admin, schema, user_manage | Full access and system administration |
| `editor` | read, write, create, delete | Read and write data |
| `viewer` | read | Read-only access |
| `none` | — | No access (disabled account) |

Built-in roles cannot be renamed or deleted.

### Custom Roles

Create custom roles to model your organization's access patterns. Custom roles start with no global entitlements and open no database. Name their databases when you create them, give them entitlements with `PUT /auth/role-entitlements`, and narrow single databases with per-database privileges.

**List all roles:**

```bash
curl -X GET http://localhost:7474/auth/roles \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

Response:

```json
["admin", "editor", "viewer", "analyst", "auditor"]
```

**Create a custom role:**

```bash
curl -X POST http://localhost:7474/auth/roles \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "analyst", "databases": ["analytics", "reporting"]}'
```

`databases` is the role's [database allowlist](#database-allowlist), stored in the same step as the role. Without it the new role opens **no database**, and the answer says so:

```json
{"name": "analyst", "databases": []}
```

**Rename a custom role:**

```bash
curl -X PATCH http://localhost:7474/auth/roles/analyst \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "data_analyst"}'
```

Renaming a role automatically updates the allowlist and all user assignments.

**Delete a custom role:**

```bash
curl -X DELETE http://localhost:7474/auth/roles/data_analyst \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

A role cannot be deleted while any user is assigned to it.

---

## Entitlements

Entitlements are the individual permissions that can be assigned to roles. Query the full canonical list from the API:

```bash
curl -X GET http://localhost:7474/auth/entitlements \
  -H "Authorization: Bearer $TOKEN"
```

### Global Entitlements

These apply server-wide and are assigned to roles by default (built-in roles) or via configuration (custom roles).

| ID | Name | What It Controls |
|---|---|---|
| `read` | Read | Cypher MATCH, search, metrics, status, Bifrost/GraphQL reads, MCP reads |
| `write` | Write | Cypher CREATE/DELETE/SET/MERGE, registered `MODE WRITE` procedures, embed triggers, search rebuild, GraphQL mutations |
| `create` | Create | Resource creation operations |
| `delete` | Delete | Delete operations (e.g. GDPR delete) |
| `admin` | Admin | Role management, database access/privileges, backup, GPU config, system administration, and the procedures `SHOW PROCEDURES` lists as `admin` (for example `db.stats.*`, `dbms.listConfig`, `db.clearQueryCaches`, `db.cdc.query`, `db.txlog.*`; a registered `MODE ADMIN` or `MODE DBMS` procedure is one of them) |
| `schema` | Schema | CREATE/DROP INDEX and CONSTRAINT via Bolt, registered `MODE SCHEMA` procedures |
| `user_manage` | User Management | Create, update, delete user accounts (distinct from admin) |

### Per-Database Entitlements

These apply per database and are controlled through the allowlist and privileges APIs.

| ID | Name | What It Controls |
|---|---|---|
| `database_see` | Database: See | Database appears in `SHOW DATABASES` and the catalogue |
| `database_access` | Database: Access | Role can run queries against this database |
| `database_read` | Database: Read | Read operations (MATCH, property reads) on this database |
| `database_write` | Database: Write | Write operations (CREATE, DELETE, SET, MERGE) on this database |

---

## Per-Database Access Control

### Database Allowlist

The allowlist controls which roles can **see** and **access** which databases. Each role has a list, `databases`:

| `databases` | The role opens |
|---|---|
| `["*"]` | every database, also those created later |
| `["analytics", "reporting"]` | exactly these |
| `[]` | no database |

`"*"` must be the only entry; beside names it is refused (HTTP 400). A user opens a database when at least one of their roles opens it. The built-in roles have `["*"]` until you change it. A role without a stored list, or with one that can't be read, opens no database, and the server's log names it at the start.

A name need not belong to an existing database. It is stored as given and opens the database once one has that name.

**View current allowlist:**

```bash
curl -X GET http://localhost:7474/auth/access/databases \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

Response:

```json
[
  {"role": "admin", "databases": ["*"]},
  {"role": "analyst", "databases": ["analytics", "reporting"]},
  {"role": "auditor", "databases": []},
  {"role": "editor", "databases": ["*"]},
  {"role": "viewer", "databases": ["public_data"]}
]
```

Every role is listed, also one that opens nothing.

**Set allowlist for a single role:**

```bash
curl -X PUT http://localhost:7474/auth/access/databases \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "role": "analyst",
    "databases": ["analytics", "reporting"]
  }'
```

**Set allowlist for multiple roles at once:**

```bash
curl -X PUT http://localhost:7474/auth/access/databases \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "mappings": [
      {"role": "analyst", "databases": ["analytics", "reporting"]},
      {"role": "auditor", "databases": ["audit_logs"]}
    ]
  }'
```

`databases` is required for each role; a request without it is refused and changes nothing.

**Upgrade note for v1.5.6** — Until v1.5.5 an empty list, and a role without a list, meant *all* databases. The first start of v1.5.6 stores `["*"]` for every role that opened all databases in this way, so the access of existing roles does not change. From then on:

- `[]` means none. A script that sends `"databases": []` to open all databases must send `["*"]`.
- A new role opens nothing until its databases are named. A script that creates a role for all databases needs one more field: `{"name": "analyst", "databases": ["*"]}`.

In Neo4j, too, a new role reads no data, and access to all databases is a grant of its own. See [Per-Database RBAC](../security/per-database-rbac.md#upgrading-to-v156-and-going-back).

### Per-Database Privileges

Each role contributes its own database permissions. Its global entitlements come from `PUT /auth/role-entitlements` or the built-in defaults. A role needs global `read` to use a database and global `write` to write. A database entry narrows that role’s permissions. Without an entry the role keeps its global permissions. The login receives the union of the resulting grants.

**Upgrade check for v1.5.5** — Review users who hold multiple roles. An editor who also has a read-only change-feed role can now write through the editor role even when only the feed role has a database entry. To make that database read-only for the user, restrict every role that grants write access. A grant on one role cannot borrow another role’s entitlements.

**View current privileges:**

```bash
curl -X GET http://localhost:7474/auth/access/privileges \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

Response:

```json
[
  {"role": "analyst", "database": "analytics", "read": true, "write": false},
  {"role": "analyst", "database": "reporting", "read": true, "write": true},
  {"role": "auditor", "database": "audit_logs", "read": true, "write": false}
]
```

**Set privileges:**

```bash
curl -X PUT http://localhost:7474/auth/access/privileges \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '[
    {"role": "analyst", "database": "analytics", "read": true, "write": false},
    {"role": "analyst", "database": "reporting", "read": true, "write": true}
  ]'
```

### Procedure Privileges

A procedure that needs administrator rights (the change-feed procedure `db.cdc.query`, for example) can be granted to a role with Neo4j's statement, so that a non-admin login can run it without other administrator rights:

```cypher
// On the system database, as an administrator
GRANT EXECUTE BOOSTED PROCEDURE db.cdc.* ON DBMS TO cdc_reader
REVOKE EXECUTE BOOSTED PROCEDURE db.cdc.* ON DBMS FROM cdc_reader
SHOW PRIVILEGES
SHOW ROLE cdc_reader PRIVILEGES
```

- A procedure is named exactly or with a glob: `*` stands for any characters, dots included, and `?` for one. Several names and several roles can be listed, separated by commas.
- `BOOSTED` lets the role run the matching procedures even when they need administrator rights. A plain `EXECUTE PROCEDURE` grant is recorded and listed, but adds nothing to what the role may already run.
- The grant doesn't widen database access. The role still needs the global `read` entitlement and read access to each database the procedure reads; give it read access only on that database to keep it to one.
- `GRANT` needs the role to exist (built-in, or created with `POST /auth/roles`); `REVOKE` from a role that doesn't exist changes nothing. Only administrators may run `GRANT`, `REVOKE` and `SHOW … PRIVILEGES`.
- Grants are read from the system database on every check, so a change applies at once to every server over the same storage. In an explicit transaction, `GRANT` and `REVOKE` take effect when it commits and are undone by a rollback. They run on the system database whichever database the transaction was opened on, as in Neo4j: an administration command as a transaction's first statement makes it an administration transaction, and after a data statement (or in a statement a procedure such as `apoc.cypher.run` runs) it fails with `Neo.ClientError.Transaction.ForbiddenDueToTransactionType`.
- Grants come only from `GRANT` and `REVOKE`: the system database runs no statement that writes graph data (`CREATE`, `MERGE`, `SET`, `DELETE`, `REMOVE`, write procedures), as in Neo4j. Deleting a role removes its grants.
- The system database accepts supported administration and `SHOW` commands and calls of system procedures (`worksOnSystem` in `SHOW PROCEDURES`). Any other procedure, and any other statement (`RETURN 1`, `RETURN COUNT { … }`, `EXISTS { … }`, `UNWIND …`, `CALL { … }`), fails there with `Neo.ClientError.Statement.SemanticError`, and so does a procedure call whose `YIELD`, `WHERE` or `RETURN` reads the graph (a `COUNT`, `EXISTS` or `COLLECT` subquery, a pattern comprehension or a pattern expression). A `SHOW` command's tail filters, orders, pages and projects the command's columns only: another clause after `YIELD` (`WITH`, `UNWIND`, `CALL { … }`, `MATCH`, a write) and an expression that reads the graph fail with Neo4j's `Neo.ClientError.Statement.SyntaxError` ("The COUNT expression is not valid on SHOW commands.", "Pattern expressions are not valid on SHOW commands.", "Invalid input 'WITH' …"). All of this holds on every route (directly, after `USE system`, in a statement `apoc.cypher.run` or a `CALL { }` runs, and through the embedded executor: `DB.GetCypherExecutor`, `DB.ExecuteCypher`, `DB.Cypher`). On a user database a `SHOW` tail may read the graph, as in Neo4j. A system procedure that reads the graph, such as `db.labels()`, sees none of the records the system database keeps. `EXPLAIN` of an administration command runs nothing, and `PROFILE` runs it, on both parsers.
- A custom procedure (`apoc.custom.installProcedure` / `declareProcedure`, `CREATE PROCEDURE`) is one for the whole server, whichever database it was installed from. Installing, replacing or dropping one (`apoc.custom.dropProcedure`, `DROP PROCEDURE`) needs the `admin` entitlement, as APOC 5 marks `installProcedure` and `dropProcedure` admin-only; `SHOW PROCEDURES` lists them with `admin` true. A call of a custom procedure is never answered from the result cache, so a call after a replacement runs the new body.
- A custom procedure's body runs like a statement `apoc.cypher.run` runs, with the caller's permissions: an administration command in it fails with `Neo.ClientError.Transaction.ForbiddenDueToTransactionType`, whoever calls the procedure.
- A role's name has one form everywhere: `ROLE_ops`, `Ops` and `ops` name the role `ops`.
- "Admin" means the `admin` entitlement, whatever the role holding it is called: `dbms.listConnections` lists every connection only to a principal with it (any other sees its own, as in Neo4j). Personal API tokens are available to every authenticated user and inherit only that user’s identity and permissions.
- A statement that selects a database with `USE`, at the top level, in `CALL { }` or in a statement a procedure runs, goes through one router: in a transaction it must stay on the transaction's database (`Neo.ClientError.Statement.AccessMode` otherwise), and on the system database the rules above apply.
- Cypher `CREATE USER` requires fine-grained access control. With FGAC off, use `POST /auth/users` with the `user_manage` entitlement.
- `DROP ROLE` is Neo4j Community's `Neo.ClientError.Statement.UnsupportedAdministrationCommand`; roles are deleted with `DELETE /auth/roles/{name}`.
- `GRANT IMMUTABLE` / `REVOKE IMMUTABLE` follow Neo4j: immutable privileges can be granted and revoked only while authentication is disabled; with it enabled, `GRANT IMMUTABLE` and any `REVOKE` of an immutable privilege fail with `Neo.ClientError.Security.Forbidden`. `REVOKE IMMUTABLE` removes only an immutable privilege; a plain `REVOKE` removes either. `SHOW PRIVILEGES` reports it in the `immutable` column.
- A procedure name or glob may be backticked, whole or in parts (`` `db.cdc.*` ``, ``db.`cdc`.*``); it is stored unquoted.
- `SHOW PRIVILEGES` lists the procedure privileges in Neo4j's columns (`access`, `action`, `resource`, `graph`, `segment`, `role`, `immutable`) and takes `YIELD` and `WHERE`. Other privilege statements (`GRANT ROLE`, `DENY`, graph privileges) aren't supported.

A change-feed reader, set up once:

1. Create the role with its database (`POST /auth/roles` with `"databases": ["orders"]`), give it the `read` entitlement (`PUT /auth/role-entitlements`) and read access on its database only (`PUT /auth/access/privileges`), and assign it to the worker login.
2. Run `GRANT EXECUTE BOOSTED PROCEDURE db.cdc.* ON DBMS TO cdc_reader` on the system database as an administrator.

### How Access Is Resolved

When a user queries a database, NornicDB resolves access in this order:

1. **Allowlist check** — Can this user's role(s) see and access this database?
2. **Global entitlements** — The roles' global entitlements (stored overrides, else the built-in defaults) gate the rest: without `read` the user can use no database; without `write` it writes none.
3. **Privileges check** — Is there a (role, database) privilege entry? If yes, it decides read and write within the entitlements.
4. **Global fallback** — If no privilege entry, the global entitlements decide (admin/editor = read+write, viewer = read-only).

HTTP, Bolt, gRPC, GraphQL, MCP and plugins resolve access through this one resolver, and decide a statement's permissions with one decision, so a change to a role's entitlements or privileges applies at once on every transport. A statement that only writes (`CREATE`, and `SET` or `DELETE` of what it created) needs write but not read on the database, as in Neo4j, where a principal with `WRITE` but no `READ` can run `CREATE`; a statement that reads the graph (`MATCH`, `MERGE`, `CALL`, a `WHERE`, a `COUNT { }` or `EXISTS { }` subquery, a pattern comprehension) needs read, since NornicDB doesn't hide individual records from a read.

When a new database is created, by a statement over any protocol, as a Qdrant collection or by publishing a prepared import, the **admin** role and the creating user's roles are automatically granted full access: the database is added to their lists, unless a list is `["*"]`, which opens it already. If that fails, the database exists and the statement answers with an error that says so. Publishing the same import again then completes it, for the roles of the user who published it first; when it is complete, a repetition changes no list.

---

## User Management

### Create Users

```bash
curl -X POST http://localhost:7474/auth/users \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "username": "alice",
    "password": "SecurePass123!",
    "roles": ["analyst"]
  }'
```

Response:

```json
{
  "username": "alice",
  "email": "alice@localhost",
  "roles": ["analyst"],
  "created_at": "2026-04-01T10:30:00Z",
  "disabled": false
}
```

Without `roles`, or with an empty list, the user has **no role** and opens no database, and the answer says so:

```json
{"username": "alice", "roles": [], "notice": "This account has no role, so it opens no database. An administrator can assign a role to it."}
```

Such a user can sign in; the first access to a database is refused with the same sentence.

**Upgrade note for v1.5.6** — Until v1.5.5 a user created without `roles`, or with an empty list, got the role `viewer`, which reads all databases. A script that relies on this must name the role: `"roles": ["viewer"]`. Existing users keep their roles.

### Users of an Identity Provider

An account belongs to one person of the configured OAuth provider: the pair of its issuer (`NORNICDB_OAUTH_ISSUER`) and the `sub` it sends. An administrator can also link it to a provider's name with `SET AUTH` ("Another provider", below). The user name only names a new account. A person whose name is taken here, by a native account or by somebody else, is refused with an error, and the server logs one warning with the user name, the issuer and the `sub` (`oauth_subject`).

If the account is meant for this person, link it. The person then signs in to it and has its roles; a password that the account has keeps working:

```bash
curl -X PUT http://localhost:7474/auth/users/alice \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"oauth_subject": "idp-2"}'
```

An empty `oauth_subject` removes the link and everything that sign-ins through the provider left on the account. `GET /auth/users` shows all links of each account with their providers:

```json
{"username": "alice", "roles": ["analyst"], "links": [{"provider": "https://identity.example", "subject": "idp-2"}]}
```

**A change of the link ends all tokens of the account**, for good: sessions, cookies and API tokens, also those of a native login. Whoever uses the account afterwards signs in again and creates new API tokens. The same link sent again changes nothing.

With [fine-grained access control](../security/fine-grained-access-control.md#link-users-to-the-configured-oauth-provider) an account can also have a link that `SET AUTH '<name>'` wrote. As long as it does, a request with `oauth_subject` is refused with 409 and changes nothing, because the person of that link would still get in. The answer names the statement that removes it. While fine-grained access control is off, these links are shown but open nothing.

**Another provider.** Links by issuer, which are those of first sign-ins and of `oauth_subject`, belong to the address in `NORNICDB_OAUTH_ISSUER`. A new address is a new provider, whose people have to be linked again; a slash at its end makes no difference. Links by name stay with the name: see [Before you point a provider name at another issuer](../security/fine-grained-access-control.md#before-you-point-a-provider-name-at-another-issuer).

The first sign-in through the provider creates the account with the roles its `roles` claim names: a built-in role, or a role that exists here under that name. `developer` stands for `editor` when no role has that name. Other names are ignored. Without a claim, with an empty one, or with unknown names only, the user has no role and opens no database, and the server logs a warning with the user name at each sign-in. Assign a role with the request below.

Later sign-ins keep the stored roles, so changes you make here last, and changes at the provider have to be made here too.

**Upgrade note for v1.5.6** — Until v1.5.5 a sign-in opened the account with the *name* the provider sent, whoever had it: a person called `admin` there became the administrator here. Accounts that were used through the provider before the upgrade have no link, and nothing in them tells whether a sign-in created them, took them over, or who that was. So **nobody can sign in to them through the provider until you have linked them**, and sessions and API tokens from before the upgrade end. Native passwords keep working. Before you upgrade, make sure that you can sign in as an administrator with a password.

1. List the accounts that wait for a decision:

   ```bash
   curl -s http://localhost:7474/auth/users -H "Authorization: Bearer $ADMIN_TOKEN" \
     | jq '.[] | select(.metadata.auth_method == "oauth" and .links == null) | {username, roles}'
   ```

2. For an account of a person at the provider, look up their `sub` there, or take it from the warning in the log after they tried to sign in, and link it as above. Check that the name in the log is really this person's: anybody with that name at the provider causes the same warning.
3. For a native account, send `"oauth_subject": ""`. A login with its password or passkey does the same.
4. Review the roles. Until v1.5.5 a user without a known role in the claims got the role `viewer`, and custom roles were ignored. These accounts keep `viewer`, because they can't be told from users who were given it on purpose. If a native administrator account was in the list, review all users and roles: whoever signed in under its name could change them.

### Update User Roles

```bash
curl -X PUT http://localhost:7474/auth/users/alice \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"roles": ["analyst", "viewer"]}'
```

The roles replace the user's roles. An empty list takes them all; without `roles` they stay. The same request can change `disabled` and `oauth_subject`; all its parts are applied together or not at all.

### List Users

```bash
curl -X GET http://localhost:7474/auth/users \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

### Disable a User

```bash
curl -X PUT http://localhost:7474/auth/users/alice \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"disabled": true}'
```

### Delete a User

```bash
curl -X DELETE http://localhost:7474/auth/users/alice \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

### User Profile (Self-Service)

Users can update their own password and profile without admin privileges:

```bash
# Change password
curl -X POST http://localhost:7474/auth/password \
  -H "Authorization: Bearer $USER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "old_password": "OldPass123!",
    "new_password": "NewSecurePass456!"
  }'

# Update profile metadata
curl -X PUT http://localhost:7474/auth/profile \
  -H "Authorization: Bearer $USER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "email": "alice@example.com",
    "metadata": {"department": "Engineering", "team": "Data"}
  }'
```

### User Storage

User accounts are stored as nodes in the **system database**:

- Persisted immediately on create/update/delete
- Loaded automatically on server startup
- Included in database backups
- Internal database IDs and password hashes are never exposed in API responses

---

## Authentication

### Login (Get Token)

```bash
curl -X POST http://localhost:7474/auth/token \
  -d "grant_type=password&username=alice&password=SecurePass123!"
```

Response:

```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIs...",
  "token_type": "Bearer",
  "expires_in": 86400
}
```

### Using Tokens

```bash
# Authorization header
curl http://localhost:7474/db/nornic/tx/commit \
  -H "Authorization: Bearer eyJhbGciOiJIUzI1NiIs..."

# Or API key header
curl http://localhost:7474/db/nornic/tx/commit \
  -H "X-API-Key: ndb_sk_abc123..."
```

### API Keys

For service-to-service communication, generate an API token via the admin endpoint (requires the `admin` permission):

```bash
curl -X POST http://localhost:7474/auth/api-token \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "backend-service", "role": "editor"}'
```

---

## Security Features

### Account Lockout

After repeated failed login attempts, accounts are locked automatically. Set the threshold with `compliance.max_failed_logins` or `NORNICDB_MAX_FAILED_LOGINS` and the duration with `compliance.lockout_duration` or `NORNICDB_LOCKOUT_DURATION`. The defaults are five attempts and 15 minutes.

### Password Policy

The minimum password length is configurable via `auth.min_password_length` (default 8). Complexity rules (uppercase / number / special-character requirements) are not exposed through configuration today — passwords are validated only against the minimum length.

```yaml
auth:
  min_password_length: 12
```

Passwords are hashed using **bcrypt** with automatic salt generation. Plain-text passwords are never stored.

### Session Management

`POST /auth/logout` expires the browser cookie and revokes the account JWT used for that request. The response includes a revocation receipt with an opaque ID, scope and UTC timestamp. Repeating logout with the same revoked token returns the same receipt while its token-scoped revocation record is retained. Requests with an absent, invalid or expired token only clear the cookie. Other tokens for that account continue working until account rotation.

`POST /auth/token/rotate` revokes every JWT for the signed-in account. An authorized account administrator can do the same for another account with `POST /auth/users/{username}/token/rotate`. Clients must authenticate again to get a new session. Account rotation invalidates existing bearer-backed Bolt sessions at the next authorization check. Passwords, passkeys and other sign-in credentials can still be used to authenticate.

To revoke just the token presented by an API client, send it to logout:

```sh
curl -X POST https://graph.example.com/auth/logout \
  -H "Authorization: Bearer $NORNICDB_TOKEN"
```

A successful response is HTTP 200 with `status` and, when the caller may read it, a `receipt` containing `id`, `scope: "token"`, and `revoked_at`. Delete the local token after logout. A request without a valid token clears only the browser cookie and has no receipt. To revoke **all** account JWTs, sign in with another valid credential and call `POST /auth/token/rotate`, or use **Security & API Tokens → Account sessions → Rotate JWT key and sign out everywhere**. An authorized administrator can rotate another account's key in **User Management**. Rotation returns an account-scoped receipt and a new `jwt_key_id` only when the caller has the corresponding read entitlements; it also signs out the account whose key was rotated. API clients must replace their tokens after rotation.

An account's JWT signing key is derived from the configured server secret, the immutable account ID and a random generation stored with the account. Rotation replaces the generation and clears its token revocation records. Pre-upgrade local JWTs work under their original expiration rules until their account is rotated. Cluster JWTs keep their separate cluster identity and issuance contract.

For accounts that issue their own JWTs, register the public key as `jwt_public_key` when creating or rotating the account key. Use unpadded base64url of DER SubjectPublicKeyInfo (SPKI). Existing raw 32-byte Ed25519 public keys remain supported in the same base64url encoding. Keep the private key in the client.

Choose an issuer algorithm in this order when both parties support it.

| Preference | JWT `alg` | Public key |
| --- | --- | --- |
| Post-quantum | `ML-DSA-87`, `ML-DSA-65`, `ML-DSA-44` | Matching FIPS 204 parameter set. Choose ML-DSA-87 for the NSA CNSA 2.0 signature profile. |
| Classical | `Ed25519` | Ed25519. Existing `EdDSA` JWTs remain supported with Ed25519 keys. |
| Classical | `ES256` | ECDSA P-256. Use the JWS 64-byte signature encoding. |
| RSA compatibility | `PS256`, `RS256` | RSA with a modulus of at least 3,072 bits by default. Prefer PSS for new issuers. |

Use `typ=nornicdb-account+jwt` and the current `jwt_key_id` as `kid`. Include the account ID in `sub`, the exact `username`, a unique `jti`, and a future Unix `exp`. Account creation and `GET /auth/me` return both IDs. Verification checks the key type, declared algorithm, and current key ID. Authorization uses the account's current roles. Rotation clears the registered key or replaces it with a new one. Include the native account password as `password` when replacing your own key.

The server rejects unsupported algorithms and keys at registration or verification. For a legacy RSA issuer, set `NORNICDB_AUTH_ACCOUNT_JWT_MIN_RSA_BITS=2048` or `auth.account_jwt_min_rsa_bits: 2048`. Set `NORNICDB_AUTH_ACCOUNT_JWT_DENY_RSA=true` or `auth.account_jwt_deny_rsa: true` to block RSA account keys regardless of size. These controls apply to account-issued JWTs. Server-issued HS256 tokens retain their existing format. Native TLS certificates have their own `NORNICDB_TLS_DENY_RSA` setting.

See [RFC 9964](https://www.rfc-editor.org/rfc/rfc9964.html) for ML-DSA in JWS, [NIST SP 800-57](https://csrc.nist.gov/pubs/sp/800/57/pt1/r5/final) for classical key strengths, and the [NSA CNSA 2.0 FAQ](https://www.nsa.gov/Portals/75/documents/CNSA%20Suite%20documents%2009-2026/CSI_CNSA_2.0_FAQ_.pdf) for the national security systems profile.


Single-token revocations persist on the account and apply to HTTP, MCP and bearer-backed Bolt authorization. Expired entries are eligible for pruning during logout and are removed by account rotation. A token with no expiration keeps its revocation record until rotation. At 128 retained entries, the next logout rotates the account JWT generation, returns an account-scoped receipt, and invalidates every existing JWT for that account. Clients must authenticate again; a repeated logout with the old token only clears its cookie because the token no longer verifies. Revocation or rotation must persist successfully before the server returns a receipt. The audit event carries a receipt ID and account identity. If stored revocation data is damaged, the affected account is disabled and its JWT generation quarantined rather than admitting a previously revoked token; an administrator can repair and re-enable it.

The presented NornicDB-issued bearer token cannot authenticate after logout revokes it. Other tokens remain subject to the current account and role checks below. Token expiration applies only when configured; tokens with no expiration do not become invalid merely because time passes.

A principal's roles are read from the user store on every request, by one owner: for a Bearer token and for Basic credentials (whose password check the server caches for 30 seconds, but not the roles; a changed password stops working at once, on HTTP, Bolt and gRPC) on HTTP and gRPC, and for a Bolt session before every statement and transaction. A role removed from a user, or deleted (which removes it from every user), stops applying at once, as Neo4j applies role changes at once. A deleted or disabled account, or another account created later under the same name, authorizes nothing: its token is refused (HTTP 401) and its open Bolt session runs no statement. A cluster node's token (from `/api/v1/auth/cluster-token`) is not a user account and keeps its own role.

### FGAC account security entitlements

The FGAC catalog exposes these DBMS actions. For managed accounts, use the target username in `scope.properties` to limit a grant. An empty selector covers every account.

| Entitlement | Access |
| --- | --- |
| `dbms.user.jwt.read`, `dbms.user.self.jwt.read` | Read the account's current `jwt_key_id` in account API responses. |
| `dbms.user.jwt.set`, `dbms.user.self.jwt.set` | Supply a JWT public key at account creation or replace a registered key. |
| `dbms.user.jwt.rotate`, `dbms.user.self.jwt.rotate` | Rotate the account's JWT key. The managed route also requires `dbms.user.alter`. |
| `dbms.user.revocation.read`, `dbms.user.self.revocation.read` | Receive revocation receipts for an authorized operation. Logout still revokes the token when receipt access is denied. |
| `dbms.user.self.passkeys.read` | List enrolled credential descriptors and see enrolled IDs in registration exclusions. |
| `dbms.user.self.passkeys.manage` | Enroll or remove the signed-in account's credentials with password confirmation. |

Fresh FGAC catalogs assign self-service grants to `public` and the managed grants to the installation administrator. Existing catalogs retain their assignments. Add the new grants through **Fine-grained entitlements** or `PUT /auth/fgac/catalog`. Public sign-in capability discovery is available through `GET /auth/config`. Credential records and token revocation records live in the system database.

### Passkeys and hardware security keys

Set `NORNICDB_AUTH_WEBAUTHN_ORIGIN` to the browser's HTTPS origin, for example `https://graph.example.com`. Local development can use `http://localhost:7474`. The origin includes any non-default port and no path. Leave the setting unset to disable WebAuthn. Browser sessions issued by password or passkey honor `NORNICDB_AUTH_TOKEN_EXPIRY`, which defaults to 24 hours in the CLI configuration.

Pending passkey ceremonies expire after five minutes. The server accepts at most 128 pending login challenges per connection peer and 128 pending enrollment challenges per account, within a 2,048-challenge global limit. A peer at its limit receives HTTP 429; other peers can continue. The login limit uses the connection address, not caller-supplied forwarding headers. When running behind a reverse proxy, the proxy is the peer for this limit.

In **Security & API Tokens**, open **Passkeys and security keys**, confirm your native account password, and enroll a passkey. Use **Sign in with a passkey or security key** on the login page. A FIDO2 YubiKey with a PIN and an available discoverable credential slot can be used through the browser's security key prompt. Removing the credential prevents new sign-ins with it. Use account rotation to revoke sessions already issued.

### Role Records

A role's entitlement overrides, database allowlist and database privileges are written only for a role that exists: a write for a missing role fails (HTTP 400, `Neo.ClientError.General.SchemaViolation`) and changes nothing. Each request is one transaction, so a batch (`mappings`, the privilege matrix) applies all of its entries or none, and a write racing the role's deletion or rename can't commit alongside it.

---

## Configuration

```yaml
auth:
  enabled: true
  username: admin
  password: "${ADMIN_PASSWORD}"
  jwt_secret: "${NORNICDB_AUTH_JWT_SECRET}"  # Min 32 characters
  token_expiry: 24h
  min_password_length: 12
```

```bash
# Required: JWT signing secret (min 32 characters)
export NORNICDB_AUTH_JWT_SECRET="your-super-secret-jwt-key-min-32-chars"

# Optional: Disable auth for development
export NORNICDB_AUTH=none
```

The auth block above configures password length and token expiry. The compliance block configures lockout and `session_timeout` for native password and passkey sessions. The effective absolute lifetime of those tokens is the shorter of `auth.token_expiry` and `compliance.session_timeout` (30 minutes by default). Requests do not extend that lifetime. Bcrypt cost and password complexity rules beyond minimum length are not exposed through configuration.

---

## Endpoint Protection

This table describes RBAC with FGAC disabled. When FGAC is enabled, consult
the [FGAC HTTP route grants](../security/fine-grained-access-control.md#http-route-grants)
as well as the database and graph grants for the operation. In particular,
`GET /auth/entitlements` then requires `dbms.security.policy.manage`, which
also allows changing policy.

| Endpoint | Required Permission |
|---|---|
| `GET /health` | None (public) |
| `GET /status` | read |
| `GET /metrics` | read |
| `POST /db/{db}/tx/commit` | read or write (per-database) |
| `POST /nornicdb/search` | read |
| `POST /auth/users` | user_manage |
| `GET/POST /auth/roles` | admin |
| `GET/PUT /auth/access/databases` | admin |
| `GET/PUT /auth/access/privileges` | admin |
| `GET /auth/entitlements` | read |
| `POST /gdpr/export` | read |
| `POST /gdpr/delete` | delete |
| `POST /gdpr/{database}/export` | read on the selected database |
| `POST /gdpr/{database}/delete` | read, write and delete on the selected database |
| `GET /admin/*` | admin |

The GDPR rows list route permissions. Under role-based access, export also requires read access to the default database. Erasure requires both read and write access there and `"confirm": true` in the request. Users can target their own subject ID. Acting on someone else's behalf requires admin permission. With fine-grained access enabled, the server checks access to the default database and the corresponding `dbms.gdpr.self.*` or `dbms.gdpr.user.*` privilege.

---

## Audit Integration

All authentication and access events are logged:

```json
{
  "timestamp": "2026-04-01T10:30:00Z",
  "event_type": "LOGIN",
  "user_id": "usr_abc123",
  "username": "alice",
  "ip_address": "192.168.1.100",
  "user_agent": "Mozilla/5.0...",
  "success": true
}
```

See **[Audit Logging](audit-logging.md)** for full details.

---

## Compliance Mapping

| Requirement | NornicDB Feature |
|---|---|
| GDPR Art. 32 | Access controls, authentication |
| HIPAA §164.312(a)(1) | Unique user identification |
| HIPAA §164.312(d) | Person or entity authentication |
| FISMA AC-2 | Account management |
| SOC2 CC6.1 | Logical access controls |

---

## See Also

- **[Entitlements Reference](../security/entitlements.md)** — Canonical list of all assignable entitlements
- **[Per-Database RBAC & Lockout Recovery](../security/per-database-rbac.md)** — Allowlist details and admin lockout recovery
- **[Encryption](encryption.md)** — Data protection at rest
- **[Audit Logging](audit-logging.md)** — Access and event audit trails
- **[HIPAA Compliance](hipaa-compliance.md)** — Healthcare compliance mapping
- **[Multi-Database Guide](../user-guides/multi-database.md#system-database)** — System database and user storage
