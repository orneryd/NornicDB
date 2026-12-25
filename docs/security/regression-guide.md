# Defensive Security Regression Guide

**How to run a defensive security regression against an isolated local NornicDB instance: dummy credentials and data, then verify authentication, role permissions, database isolation, and audit logging. Existing tests carry the weight; manual probes confirm the running instance.**

This guide is the verification companion to the control docs: [http-security.md](http-security.md) (transport hardening), [per-database-rbac.md](per-database-rbac.md) (allowlist and privileges), and [entitlements.md](entitlements.md) (permission mapping). The Qwen PR review harness (`scripts/qwen-review/`) references it when a PR touches the security surface, so review findings can name a replayable probe instead of a speculative risk.

## When to run it

Before merging a change that touches authentication, roles and database access, the HTTP/Bolt security surface, secrets handling, or audit trails. Run the focused test commands first; start the local instance and replay the probes when the change alters runtime behavior or you need evidence from a live server.

Prerequisites on a fresh checkout: `pkg/server` tests link the llama.cpp static library, so run `bash scripts/hydrate-llama-cpu-libs.sh` once (needs Docker). `cmd/nornicdb` tests and builds need the embedded UI unless the `noui` build tag is used; the commands below pass `-tags noui`, which skips `ui/dist` entirely.

## Start an isolated instance with dummy credentials and data

1. Set up a scratch directory and choose two free loopback ports. Keep the same
   shell for the command examples:

   ```bash
   REGRESSION_DIR="$(mktemp -d /tmp/nornic-regress.XXXXXX)"
   HTTP_PORT=17479
   BOLT_PORT=17689
   BASE_URL="http://127.0.0.1:$HTTP_PORT"
   go build -tags noui -o "$REGRESSION_DIR/nornicdb" ./cmd/nornicdb
   ```

2. Start the server with dummy credentials. The built-in admin user is `admin`
   and the default database is `nornic`. Confirm the ports are free before starting.
   If startup fails, resolve the error before using `BASE_URL`.

   ```bash
   "$REGRESSION_DIR/nornicdb" serve \
     --data-dir "$REGRESSION_DIR/data" \
     --address 127.0.0.1 \
     --http-port "$HTTP_PORT" --bolt-port "$BOLT_PORT" \
     --admin-password 'dummy-admin-password' \
     --embedding-enabled=false --mcp-enabled=false &
   REGRESSION_PID=$!
   ```

   `nornicdb init --data-dir` is optional; `serve` creates the directories it needs. On first boot the server stores the list `["*"]`, all databases, for `admin`, `editor`, and `viewer` (`pkg/auth/allowlist.go`), which is what makes the isolation probes below meaningful.

3. Once the process reports it is listening, confirm it is still running with
   `kill -0 "$REGRESSION_PID"` and check `$BASE_URL/auth/me` with the dummy admin.
   Then create dummy non-admin users:

   ```bash
   curl --fail-with-body -sS -u admin:dummy-admin-password -X POST "$BASE_URL/auth/users" \
     -H "Content-Type: application/json" \
     -d '{"username":"writer","password":"dummy-editor-password","roles":["editor"]}'
   curl --fail-with-body -sS -u admin:dummy-admin-password -X POST "$BASE_URL/auth/users" \
     -H "Content-Type: application/json" \
     -d '{"username":"reader","password":"dummy-viewer-password","roles":["viewer"]}'
   ```

4. Seed dummy data in `nornic` and create a second database for isolation checks.
   Check that each response has an empty `errors` array before continuing:

   ```bash
   curl --fail-with-body -sS -u admin:dummy-admin-password -X POST "$BASE_URL/db/nornic/tx/commit" \
     -H "Content-Type: application/json" \
     -d '{"statements":[{"statement":"CREATE (p:Person {name: \"Dummy\", tier: \"internal\"}) RETURN p.name AS name"}]}'
   curl --fail-with-body -sS -u admin:dummy-admin-password -X POST "$BASE_URL/db/nornic/tx/commit" \
     -H "Content-Type: application/json" \
     -d '{"statements":[{"statement":"CREATE DATABASE analytics"}]}'
   ```

5. Stop the instance with `kill "$REGRESSION_PID"`, wait for it to exit, and remove
   the verified scratch directory.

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

Live checks: a viewer write through `/db/nornic/tx/commit` returns HTTP `200`
with `Neo.ClientError.Security.Forbidden` in the `errors` array. An editor
write succeeds with an empty `errors` array. The user and role admin routes
require their respective management permissions.

## Verify database isolation

Existing tests:

```bash
go test ./pkg/auth -run 'TestPrivilegeDatabaseRef|TestFullDatabaseAccessMode|TestDenyAllDatabaseAccessMode|TestResolvedAccess|TestResolveDatabaseReadAccess|TestResolveDatabaseAccess|TestDatabasePopulationAccess|TestCatalogVisibility|TestLiveAllowlistModeObservesChanges'
go test ./pkg/server -run 'TestCatalogVisibility|TestHTTPShowDatabasesFiltersSingleStatement|TestHTTPCreateDatabaseFastPathGrantsCreator'
```

These cover the allowlist and per-DB read/write resolution, roles without a list that open nothing, catalog visibility filtering, live allowlist observation, and the automatic full grant to the creator of a new database. See [per-database-rbac.md](per-database-rbac.md).

Live probes: restrict `viewer` to `nornic` via `PUT /auth/access/databases`, then `SHOW DATABASES` as `reader` must not list `analytics`; a write against a non-allowlisted database is denied.

## Verify audit logging

Existing tests:

```bash
go test ./pkg/audit
go test ./pkg/server -run 'TestExplicitTransactionLifecycleExpiration_EndsTransactionAndAuditsOnce'
go test ./pkg/mcp -run 'TestNewAuditLogger|TestAuditLoggerAddSink|TestAuthMiddleware_SetAuditLoggerAndValidateHelpers'
```

`pkg/audit` covers the append-only trail: logger setup, auth events, data access, erasure, consent, alert callbacks, the shared flush, rotation, retention, a full disk, the reader, and user activity and data access reports. The server seam is `Server.SetAuditLogger` (`pkg/server/server.go`); event types include `LOGIN`, `LOGIN_FAILED`, `LOGOUT`, `ACCESS_DENIED`, `PASSWORD_CHANGE`, `ROLE_CHANGE`, and `DATA_READ`/`DATA_CREATE`/`DATA_UPDATE`/`DATA_DELETE`/`DATA_EXPORT`. Compliance settings `NORNICDB_AUDIT_ENABLED`, `NORNICDB_AUDIT_LOG_PATH`, and `NORNICDB_AUDIT_RETENTION_DAYS` are documented in [../operations/environment-variables.md](../operations/environment-variables.md); the server writes `<data_dir>/audit/audit.log` by default, rotates it at 100 MiB or 24 hours and keeps closed files for 2555 days. When a provider-backed encryption mode is configured, the encryption trail lands in `<data_dir>/encryption-audit.jsonl`.

Use the audit tests to validate the event trail. An embedded server test can
attach an audit logger with `Server.SetAuditLogger` and assert the event fields.
The standalone startup recipe above does not attach that logger.

## Defensive regression checks

For any security-relevant PR, replay these defensive probes against the isolated instance and report the concrete outcome:

| Area | Probe | Expected |
|---|---|---|
| Authentication | Unauthenticated request; wrong password; repeated failures | `401`; lockout after the configured failures |
| Role permissions | Viewer write, editor write, user management | Forbidden error in the viewer's transaction response, success for the editor, management permissions on admin routes |
| Database isolation | `SHOW DATABASES` under a restricted allowlist; write to a non-allowlisted DB | Filtered catalogue; denied write |
| Audit logging | Denied request; login; erasure | Trail entries with type, user, IP, success, path |

Each probe maps to the test families above; a finding in a review should name which probe proves or breaks the invariant.
