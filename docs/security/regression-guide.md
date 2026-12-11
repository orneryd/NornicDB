# Defensive Security Regression Guide

**How to run a defensive security regression against an isolated local NornicDB instance: dummy credentials and data, then verify authentication, role permissions, database isolation, and audit logging. Existing tests carry the weight; manual probes confirm the running instance.**

This guide is the verification companion to the control docs: [http-security.md](http-security.md) (transport hardening), [per-database-rbac.md](per-database-rbac.md) (allowlist and privileges), and [entitlements.md](entitlements.md) (permission mapping). The Qwen PR review harness (`scripts/qwen-review/`) references it when a PR touches the security surface, so review findings can name a replayable probe instead of a speculative risk.

## When to run it

Before merging a change that touches authentication, roles and database access, the HTTP/Bolt security surface, secrets handling, or audit trails. Run the focused test commands first; start the local instance and replay the probes when the change alters runtime behavior or you need evidence from a live server.

Prerequisites on a fresh checkout: `pkg/server` tests link the llama.cpp static library, so run `bash scripts/hydrate-llama-cpu-libs.sh` once (needs Docker). `cmd/nornicdb` tests and builds need the embedded UI unless the `noui` build tag is used; the commands below pass `-tags noui`, which skips `ui/dist` entirely.

## Start an isolated instance with dummy credentials and data

1. Build the CLI from the checkout under review:

   ```bash
   go build -tags noui -o /tmp/nornic-regress ./cmd/nornicdb
   ```

2. Keep every artifact in a throwaway data directory so the regression never touches the production instance:

   ```bash
   export NORNIC_DATA_DIR="$(mktemp -d /tmp/nornic-regress.XXXXXX)"
   ```

3. Start the server with dummy credentials. Authentication is on unless `--no-auth` is passed; the built-in admin user is `admin` (`DefaultAuthConfig().DefaultAdminUsername` in `pkg/auth/auth.go`). The default database is `nornic` (`Database.DefaultDatabase` in `pkg/config/config.go`). Pick free ports when a live instance already holds 7474/7687:

   ```bash
   /tmp/nornic-regress serve \
     --data-dir "$NORNIC_DATA_DIR" \
     --address 127.0.0.1 \
     --http-port 7474 --bolt-port 7687 \
     --admin-password 'dummy-admin-password' \
     --embedding-enabled=false --mcp-enabled=false
   ```

   `nornicdb init --data-dir` is optional; `serve` creates the directories it needs. On first boot the RBAC seed (`pkg/auth/allowlist.go`) gives `admin`, `editor`, and `viewer` access to all databases, which is what makes the isolation probes below meaningful.

4. Create dummy non-admin users (admin token or Basic auth works everywhere):

   ```bash
   curl -s -u admin:dummy-admin-password -X POST http://127.0.0.1:7474/auth/users \
     -H "Content-Type: application/json" \
     -d '{"username":"writer","password":"dummy-editor-password","roles":["editor"]}'
   curl -s -u admin:dummy-admin-password -X POST http://127.0.0.1:7474/auth/users \
     -H "Content-Type: application/json" \
     -d '{"username":"reader","password":"dummy-viewer-password","roles":["viewer"]}'
   ```

5. Seed dummy data in `nornic` and create a second database for isolation checks:

   ```bash
   curl -s -u admin:dummy-admin-password -X POST http://127.0.0.1:7474/db/nornic/tx/commit \
     -H "Content-Type: application/json" \
     -d '{"statements":[{"statement":"CREATE (p:Person {name: \"Dummy\", tier: \"internal\"}) RETURN p.name AS name"}]}'
   curl -s -u admin:dummy-admin-password -X POST http://127.0.0.1:7474/db/nornic/tx/commit \
     -H "Content-Type: application/json" \
     -d '{"statements":[{"statement":"CREATE DATABASE analytics RETURN name AS database"}]}'
   ```

6. Remove the instance and data directory when done (`rm -rf "$NORNIC_DATA_DIR"`). Nothing outside it is modified.

## Verify authentication

Existing tests:

```bash
go test ./pkg/auth -run 'TestCreateUser|TestAuthenticate|TestAccountLockout|TestDisabledUser|TestValidateToken|TestTokenExpiration'
go test ./pkg/server -run 'TestWithAuth_PrefersTokenOverBasic|TestWithAuth_BasicAuthSetsJWTTokenCookie|TestAuthenticationE2E_LocalhostAndTLSReverseProxy|TestHandleTokenHTTPCookieAuthenticatesMe'
go test -tags noui ./cmd/nornicdb -run 'Credential|Secret'
```

These cover user creation, authentication, lockout (`Compliance.MaxFailedLogins` = 5, `LockoutDuration` = 15 minutes by default in `pkg/config/config.go`), disabled accounts, token validation and expiry, Basic/Bearer/Cookie precedence, and credential handling in the CLI. Note the default admin account is never locked (`pkg/auth/auth.go`).

Live probes: an unauthenticated `GET /db/nornic` returns `401`; a wrong password returns `401`; `GET /auth/me` with a valid token returns the current user.

## Verify role permissions

Existing tests:

```bash
go test ./pkg/auth -run 'TestRole|TestEntitlementsAllow|TestDeleteRoleFailureChangesNothing|TestRolesAllowMatchesEffectiveEntitlementUnion'
go test ./pkg/server -run 'TestHTTPReadOnlyRoleCannotMutate|TestHTTPQueryPermissionModesMatchBolt'
```

These cover the role catalog, rename and atomic delete, the entitlements allow matrix, and the HTTP/Bolt parity of read-only enforcement. Built-in role defaults: `admin` (full access including user management), `editor` (read/write data), `viewer` (read-only) — see [entitlements.md](entitlements.md).

Live probes: `reader` (viewer) issuing a `CREATE` through `/db/nornic/tx/commit` is denied (`403`); `writer` (editor) can `CREATE` and mutate; only `admin` reaches `/auth/users` and `/auth/roles`.

## Verify database isolation

Existing tests:

```bash
go test ./pkg/auth -run 'TestPrivilegeDatabaseRef|TestFullDatabaseAccessMode|TestDenyAllDatabaseAccessMode|TestResolvedAccess|TestResolveDatabaseReadAccess|TestResolveDatabaseAccess|TestDatabasePopulationAccess|TestCatalogVisibility|TestLiveAllowlistModeObservesChanges'
go test ./pkg/server -run 'TestCatalogVisibility|TestHTTPShowDatabasesFiltersSingleStatement|TestHTTPCreateDatabaseFastPathGrantsCreator'
```

These cover the allowlist and per-DB read/write resolution, deny-all when nothing is configured, catalog visibility filtering, live allowlist observation, and the automatic full grant to the creator of a new database. See [per-database-rbac.md](per-database-rbac.md).

Live probes: restrict `viewer` to `nornic` via `PUT /auth/access/databases`, then `SHOW DATABASES` as `reader` must not list `analytics`; a write against a non-allowlisted database is denied.

## Verify audit logging

Existing tests:

```bash
go test ./pkg/audit
go test ./pkg/server -run 'TestExplicitTransactionLifecycleExpiration_EndsTransactionAndAuditsOnce'
go test ./pkg/mcp -run 'TestNewAuditLogger|TestAuditLoggerAddSink|TestAuthMiddleware_SetAuditLoggerAndValidateHelpers'
```

`pkg/audit` covers the immutable trail: logger setup, auth events, data access, erasure, consent, alert callbacks, the reader, and user activity and data access reports. The server seam is `Server.SetAuditLogger` (`pkg/server/server.go`); event types include `LOGIN`, `LOGIN_FAILED`, `LOGOUT`, `ACCESS_DENIED`, `PASSWORD_CHANGE`, `ROLE_CHANGE`, and `DATA_READ`/`DATA_CREATE`/`DATA_UPDATE`/`DATA_DELETE`/`DATA_EXPORT`. Compliance settings `NORNICDB_AUDIT_ENABLED`, `NORNICDB_AUDIT_LOG_PATH`, and `NORNICDB_AUDIT_RETENTION_DAYS` are documented in [../operations/configuration.md](../operations/configuration.md); `audit.DefaultConfig` targets `./logs/audit.log` with 7-year retention. When a provider-backed encryption mode is configured, the encryption trail lands in `<data_dir>/encryption-audit.jsonl`.

Live probe: attach a logger (or reuse a test harness) and replay a denied request and a login, then confirm the trail records the event type, user, IP, success flag, and request path.

## Red-team and pen-test mapping

For any security-relevant PR, replay these defensive probes against the isolated instance and report the concrete outcome:

| Area | Probe | Expected |
|---|---|---|
| Authentication | Unauthenticated request; wrong password; repeated failures | `401`; lockout after the configured failures |
| Role permissions | Viewer write; editor write; admin user management | `403` for viewer; success for editor; admin-only routes |
| Database isolation | `SHOW DATABASES` under a restricted allowlist; write to a non-allowlisted DB | Filtered catalogue; denied write |
| Audit logging | Denied request; login; erasure | Trail entries with type, user, IP, success, path |

Each probe maps to the test families above; a finding in a review should name which probe proves or breaks the invariant.