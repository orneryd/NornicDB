# SOC2 Compliance

**Service Organization Control 2 compliance for service providers.**

## Overview

NornicDB provides features to help organizations achieve SOC2 compliance for the Security, Availability, and Confidentiality trust service criteria.

## Trust Service Criteria

### Security (CC6)

| Criteria | Requirement | NornicDB Feature |
|----------|-------------|------------------|
| CC6.1 | Logical access controls | RBAC, JWT authentication |
| CC6.2 | Access provisioning | User management API |
| CC6.3 | Access removal | User disable/delete |
| CC6.6 | Encryption | AES-256-GCM, TLS 1.3 |
| CC6.7 | Transmission security | TLS encryption |

### Availability (A1)

| Criteria | Requirement | NornicDB Feature |
|----------|-------------|------------------|
| A1.1 | Capacity management | Metrics, monitoring |
| A1.2 | Backup procedures | Backup API |
| A1.3 | Recovery procedures | Restore API |

### Confidentiality (C1)

| Criteria | Requirement | NornicDB Feature |
|----------|-------------|------------------|
| C1.1 | Confidential data identification | Full encryption |
| C1.2 | Confidential data disposal | Secure deletion |

### Processing Integrity (PI1)

| Criteria | Requirement | NornicDB Feature |
|----------|-------------|------------------|
| PI1.1 | Processing accuracy | ACID transactions |
| PI1.4 | Error detection | Validation, checksums |

## Logical Access Controls (CC6.1)

### Authentication

JWT-based authentication is enabled by default for native deployments. Set `NORNICDB_AUTH=admin/password` for initial credentials and `NORNICDB_AUTH_JWT_SECRET=<32+ chars>` for a stable signing key across restarts; otherwise a signing key is generated at startup. Docker's explicit no-auth testing mode is separate. The minimum password length is configurable; password complexity rules and MFA are not currently exposed.

```yaml
auth:
  enabled: true
  username: admin
  password: "${ADMIN_PASSWORD}"
  jwt_secret: "${NORNICDB_AUTH_JWT_SECRET}"
  token_expiry: 24h
  min_password_length: 12
```

### Authorization

NornicDB ships built-in `admin`, `editor`, and `viewer` roles. Custom roles, per-database access (allowlist), and per-(role, database) read/write privileges are managed at runtime through the `/auth/roles`, `/auth/access/databases`, and `/auth/access/privileges` admin APIs (see [RBAC](rbac.md) and [Per-Database RBAC](../security/per-database-rbac.md)).

### Access Reviews

There is no `nornicdb soc2 access-review` subcommand. Generate access reviews from the audit log JSONL files (default `<data_dir>/audit/audit.log` and its closed files) and the live role/allowlist state:

```bash
# Active users and roles
curl -s http://localhost:7474/auth/users -H "Authorization: Bearer $ADMIN_TOKEN"

# Allowlist (which roles can see which databases)
curl -s http://localhost:7474/auth/access/databases -H "Authorization: Bearer $ADMIN_TOKEN"

# Per-(role, database) read/write privileges
curl -s http://localhost:7474/auth/access/privileges -H "Authorization: Bearer $ADMIN_TOKEN"

# Login activity for the review window
jq -c 'select(.type == "LOGIN" and .timestamp >= "2024-12-01")' \
  /var/log/nornicdb/audit.log*
```

## System Monitoring (CC7.2)

### Audit Logging

```yaml
compliance:
  audit_enabled: true
  audit_log_path: /var/log/nornicdb/audit.log
  audit_retention_days: 2555 # the default; seven calendar years are up to 2557 days
```

NornicDB writes structured JSONL for authentication, protected HTTP admission,
HTTP and Bolt statement attempts, and the explicitly instrumented security
actions. The server rotates the file and removes closed files after
`audit_retention_days`. Forward them to your log system for tamper detection and
correlation with role changes. [Audit Logging](audit-logging.md#what-is-on-the-disk-and-when)
states which events are on the disk before the client has its answer, and what a
crash or a full disk can lose.
It does not automatically record every configuration change or data read.
Preserve independent configuration history and verify the audit coverage
required by your deployment.

### Metrics & Alerting

NornicDB exposes Prometheus-compatible metrics on the telemetry listener at `:9090/metrics` (and the legacy `/metrics` route on the data plane). Alerting thresholds are not configured inside NornicDB — define them in your Prometheus or Alertmanager rules. See [Monitoring](../operations/monitoring.md) for the metric catalog and an example alerting rule set.

### Health Checks

```bash
# Health endpoint (minimal info, no sensitive data)
curl http://localhost:7474/health
# {"status": "healthy"}

# Detailed status (requires auth)
curl http://localhost:7474/status \
  -H "Authorization: Bearer $TOKEN"
```

## Change Management (CC8.1)

### Configuration Control

NornicDB does not annotate its YAML config with version metadata. Track configuration changes through your existing change-management process (Git history of the YAML, infrastructure-as-code review, etc.) and confirm the live state via `GET /admin/config` (admin permission required). Do not rely on the audit log as a complete configuration history.

### Change Logging

The following is an example record for an external change-management system, not a record NornicDB emits automatically:

```json
{
  "timestamp": "2024-12-01T10:00:00Z",
  "type": "CONFIG_CHANGE",
  "user_id": "admin",
  "setting": "compliance.session_timeout",
  "old_value": "30m",
  "new_value": "15m",
  "approved_by": "security-team"
}
```

## Risk Management (CC3.1)

### Security Defaults

NornicDB ships with secure defaults applied at startup (`pkg/config.LoadDefaults` and `pkg/server`):

- Bind address: `127.0.0.1` (localhost only) — set `NORNICDB_ADDRESS=0.0.0.0` to expose externally.
- CORS: enabled with a wildcard origin by default. Restrict origins for browser clients before exposing a listener.
- IP-based rate limiting: disabled by default.
- Storage encryption: opt-in (set `NORNICDB_ENCRYPTION_PROVIDER` and the relevant key material to enable; see [Encryption](encryption.md)).
- Auth: enabled for native deployments. Set `NORNICDB_AUTH=user/pass` for initial credentials and a stable `NORNICDB_AUTH_JWT_SECRET` for sessions across restarts. Docker's no-auth testing mode requires `NORNICDB_NO_AUTH=false` to enable auth.

### Rate Limiting

Rate limiting is disabled by default. The embedded server config provides `RateLimitEnabled`, `RateLimitPerMinute`, and `RateLimitPerHour`; when enabled, the current defaults are 10,000 requests/minute and 100,000 requests/hour per IP. Configure these before exposing a public listener.

## Backup & Recovery (A1.2, A1.3)

See [Backup & Restore](../operations/backup-restore.md) for the canonical procedure. Backups are produced through the `/admin/backup` HTTP endpoint or by snapshotting the data directory while the server is stopped. There is no `nornicdb backup`/`nornicdb restore` CLI subcommand; restore native backup files through `/admin/restore` or `db.Restore(ctx, path)`. A cold full-directory archive is restored into an empty, isolated data volume; copying a native `.backup` file into a live data directory does not restore it.

### Backup Procedures

```bash
# Trigger an admin backup over HTTP
curl -sf -X POST http://localhost:7474/admin/backup \
  -H "Authorization: Bearer $TOKEN" \
  -d "{\"output\":\"/backups/backup-$(date +%Y%m%d).json\"}"
```

### Recovery Procedures

For embedded deployments, call `db.Restore(ctx, path)` from your application code. For server deployments, stop the server, replace the data directory with the desired state (or copy in the JSON backup file), and start the server.

Point-in-time recovery is not exposed as a single command; combine WAL retention (see [WAL Compaction](../operations/wal-compaction.md)) with MVCC historical reads (see [Historical Reads & MVCC Retention](../user-guides/historical-reads-mvcc-retention.md)).

### Recovery Testing

Use a non-production environment to validate restores. The MVCC lifecycle admin API (`GET /admin/databases/{db}/mvcc`) reports lifecycle state after a restore so operators can confirm the target's MVCC head metadata is healthy before promoting the instance.

## Encryption (CC6.6, CC6.7)

### At Rest

```yaml
database:
  encryption: aes-256
```

Configure [external key material](encryption.md) before creating the store.

### In Transit

```yaml
server:
  tls:
    enabled: true
    cert_file: /etc/nornicdb/server.crt
    key_file: /etc/nornicdb/server.key
```

## Compliance Reporting

### Collect SOC 2 Evidence

NornicDB does not provide a `soc2 report` CLI command or generate an evidence
PDF. Collect the records below for the audit period from your configured
logging, monitoring, backup, and access-review systems, then assemble the
report in your organization's compliance workflow.

### Evidence to Collect

- User access reviews
- Authentication logs
- Configuration changes
- Security incidents
- Backup verification
- System uptime metrics

## Control Evidence

### CC6.1 - Access Control Evidence

```sql
-- Active users and roles
MATCH (u:User) RETURN u.username, u.roles, u.last_login

-- Failed login attempts
MATCH (e:AuditEvent {type: 'LOGIN_FAILED'})
RETURN e.username, e.ip_address, e.timestamp
```

### CC7.2 - Monitoring Evidence

```bash
# System metrics
curl http://localhost:7474/metrics -H "Authorization: Bearer $TOKEN"

# Audit log summary (last month)
jq -n --arg from "2024-11-01" --arg to "2024-12-01" \
  'reduce (inputs | select(.timestamp >= $from and .timestamp < $to)) as $event ({}; .[$event.type] += 1)' \
  /var/log/nornicdb/audit.log*
```

### CC8.1 - Change Evidence

If your deployment explicitly emits `CONFIG_CHANGE` records, inspect them with:

```bash
jq -c 'select(.type == "CONFIG_CHANGE")' /var/log/nornicdb/audit.log*
```

The current effective configuration is exposed at `GET /admin/config` (admin permission required).

## Compliance Checklist

### Security Controls

- [ ] Enable authentication
- [ ] Configure RBAC
- [ ] Enable TLS encryption
- [ ] Enable audit logging
- [ ] Configure rate limiting
- [ ] Set up security alerting

### Operational Controls

- [ ] Configure monitoring
- [ ] Set up backup procedures
- [ ] Test recovery procedures
- [ ] Document change management
- [ ] Conduct access reviews

### Documentation

- [ ] Security policies
- [ ] Access control matrix
- [ ] Incident response plan
- [ ] Business continuity plan
- [ ] Change management procedures

## See Also

- **[Encryption](encryption.md)** - Data protection
- **[RBAC](rbac.md)** - Access control
- **[Audit Logging](audit-logging.md)** - Monitoring
- **[HIPAA Compliance](hipaa-compliance.md)** - Healthcare
- **[GDPR Compliance](gdpr-compliance.md)** - EU requirements

