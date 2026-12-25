# HIPAA Compliance

**How NornicDB's security features satisfy HIPAA requirements.**

---

## Overview

NornicDB encrypts and protects all data in the database uniformly — not just specific fields or record types. This all-or-nothing approach simplifies HIPAA compliance because there is no need to identify, tag, or configure individual Protected Health Information (PHI) fields. Every node, edge, index, and metadata entry receives the same encryption, access control, and audit treatment.

This document maps NornicDB's built-in security features to the HIPAA Security Rule and provides a configuration guide for covered entities and business associates.

---

## HIPAA Security Rule Mapping

### Administrative Safeguards (§164.308)

| Requirement | Section | NornicDB Feature |
|---|---|---|
| Security Management | (a)(1) | Audit logging, security alerting |
| Workforce Security | (a)(3) | RBAC, user management |
| Information Access | (a)(4) | Role-based permissions, per-database access control |
| Security Training | (a)(5) | Audit trails for access review |
| Security Incidents | (a)(6) | Security event alerting |
| Contingency Plan | (a)(7) | Backup, restore, WAL recovery |

### Technical Safeguards (§164.312)

| Requirement | Section | NornicDB Feature |
|---|---|---|
| Access Control | (a)(1) | JWT authentication, RBAC, per-database roles |
| Audit Controls | (b) | audit logging with operator-managed retention |
| Integrity | (c)(1) | Authenticated storage encryption when enabled; protect audit exports with an external integrity system |
| Person Authentication | (d) | Unique user IDs, password policies |
| Transmission Security | (e)(1) | TLS 1.2+ (TLS 1.3 preferred) |

### Physical Safeguards (§164.310)

| Requirement | Section | Responsibility |
|---|---|---|
| Facility Access | (a)(1) | Your infrastructure / cloud provider |
| Workstation Security | (b) | Your organization |
| Device Controls | (d)(1) | Your organization |

---

## Encryption at Rest

NornicDB uses **full database encryption** at the storage layer. When enabled, all data is encrypted — every node, edge, property, index entry, and internal metadata. There is no per-field configuration because everything is protected equally.

```yaml
database:
  encryption: aes-256
  encryption_password: "your-secure-password-here"
```

- **Algorithm**: AES-256-GCM with PBKDF2 key derivation
- **Scope**: All data, indexes, and metadata
- **No field-level configuration needed** — encryption is all-or-nothing
- **Important**: If you lose your encryption password, your data cannot be recovered. Store it securely using a secrets manager (e.g. HashiCorp Vault, GCP Secret Manager).

---

## Access Control (§164.312(a))

### Authentication

Every user has a unique identity. NornicDB supports JWT-based authentication with configurable session policies:

```yaml
auth:
  enabled: true
  username: admin
  password: "${ADMIN_PASSWORD}"
  jwt_secret: "${NORNICDB_AUTH_JWT_SECRET}"
  token_expiry: 15m
  min_password_length: 12
```

Lockout thresholds and password complexity rules use built-in defaults (`pkg/auth/auth.go`).

### Role-Based Access Control

Define roles that enforce minimum-necessary access. NornicDB ships built-in `admin`, `editor`, and `viewer` roles, plus a runtime API for creating custom roles, assigning per-database access, and tuning per-(role, database) read/write privileges. Roles are managed at runtime, not in YAML:

```bash
# Create a "clinician" role
curl -X POST http://localhost:7474/auth/roles \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "clinician"}'

# Restrict the role to a specific database
curl -X PUT http://localhost:7474/auth/access/databases \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"role": "clinician", "databases": ["patient_records"]}'

# Grant read+write privileges within that database
curl -X PUT http://localhost:7474/auth/access/privileges \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '[{"role": "clinician", "database": "patient_records", "read": true, "write": true}]'
```

See [RBAC](rbac.md) and [Per-Database RBAC](../security/per-database-rbac.md) for the full surface, including the entitlements list and lockout-recovery procedures.

### Minimum Necessary Access

Enforce minimum-necessary access at the query level by returning only required fields:

```cypher
MATCH (p:Patient {id: $id})
RETURN p.name, p.date_of_birth
```

Combined with per-database RBAC, this ensures users only reach data relevant to their role.

---

## Audit Controls (§164.312(b))

### Audit Events

With audit logging enabled, the native server records sign-in attempts,
protected HTTP admissions, HTTP and Bolt statement attempts, and the
security-sensitive actions instrumented by the server. An external collector
is needed for tamper detection, retention, and complete operational review.

| Event | Logged Data |
|---|---|
| Authentication | User, IP, timestamp, success/failure |
| Data Access | User, database, statement hash, timestamp; no query literals or parameters |
| Data Modification | User, database, operation, timestamp |
| Data Export | Actor, target user ID, format |
| Configuration Changes | User, setting, old/new value |
| Security Events | Event type, severity, details |

### Audit Log Format

```json
{
  "id": "audit-1711967400000000000-1",
  "timestamp": "2026-04-01T10:30:00Z",
  "type": "DATA_READ",
  "user_id": "clinician-123",
  "username": "Dr. Smith",
  "resource": "database",
  "resource_id": "patient_records",
  "action": "statement_read",
  "success": true,
  "metadata": {"protocol": "http", "statement_hash": "<SHA-256 of statement text>"}
}
```

### Retention

HIPAA requires audit records to be retained for at least 6 years. Configure under `compliance:`:

```yaml
compliance:
  audit_enabled: true
  audit_log_path: "/var/log/nornicdb/audit.log"
  audit_retention_days: 2555 # the default; six years are 2190
```

The server removes closed audit files after `audit_retention_days` and never
earlier. The files are not hash chained and are as safe as their disk. Forward
them to a protected external log system for integrity monitoring and as a second
copy. [Audit Logging](audit-logging.md#what-is-on-the-disk-and-when) states which
events are on the disk before the client has its answer.

---

## Transmission Security (§164.312(e))

### TLS Configuration

All connections should use TLS. Configure HTTP and Bolt listeners separately:

```yaml
server:
  tls:
    enabled: true
    cert_file: /etc/nornicdb/server.crt
    key_file: /etc/nornicdb/server.key
  bolt_tls_enabled: true
```

The minimum TLS version, preferred version, and cipher suites are not exposed through public YAML today; they default to standard library defaults (TLS 1.2 minimum, with strong-cipher selection).

### Certificate Setup

```bash
# Generate certificates (use your CA in production)
openssl req -x509 -nodes -days 365 -newkey rsa:4096 \
  -keyout server.key -out server.crt
```

In production, use certificates issued by your organization's certificate authority or a trusted public CA.

---

## Integrity Controls (§164.312(c))

NornicDB protects data integrity through:

- **Encryption authentication** — AES-256-GCM provides authenticated encryption, detecting any tampering with stored data
- **Audit trail** — Forward the JSONL stream to an external append-only or signed log service to detect alteration or deletion
- **WAL integrity** — The write-ahead log uses checksums to detect corruption during recovery

---

## Breach Notification (§164.408)

### Detection

NornicDB does not expose declarative breach-detection thresholds (`alert_on_failures`, `alert_on_bulk_access`) through configuration. Instead, integrate the audit log JSONL stream with your existing SIEM or detection pipeline and define detection rules there. Audit events relevant to breach detection include `LOGIN_FAILED`, `ACCESS_DENIED`, `DATA_EXPORT`, and `SECURITY_ALERT` (see [Audit Logging](audit-logging.md)).

Review audit logs regularly and integrate alerts with your organization's incident response workflow.

### Response

Use the audit log JSONL files (default `<data_dir>/audit/audit.log` and its closed files) to investigate incidents:

```bash
# Filter all access during an incident window
jq -c 'select(.timestamp >= "2026-03-01" and .timestamp < "2026-03-15")' \
  /var/log/nornicdb/audit.log*
```

---

## Business Associate Agreements

When deploying NornicDB:

1. **Self-Hosted** — You are the covered entity; NornicDB is software you operate
2. **Cloud-Hosted** — Ensure you have a BAA with your cloud provider (AWS, GCP, Azure)
3. **Managed Service** — Require a BAA from the service provider

---

## Compliance Checklist

### Technical Safeguards

- [ ] Enable TLS 1.2+ for all connections
- [ ] Enable encryption at rest (AES-256-GCM)
- [ ] Configure RBAC with minimum-necessary permissions
- [ ] Enable audit logging
- [ ] Set audit log retention to 6+ years
- [ ] Configure external audit-log integrity monitoring
- [ ] Configure security alerting
- [ ] Set session timeouts and lockout policies

### Administrative Safeguards

- [ ] Document security policies and procedures
- [ ] Train workforce on data handling
- [ ] Establish incident response procedures
- [ ] Conduct regular risk assessments
- [ ] Maintain business associate agreements
- [ ] Review audit logs on a regular schedule

---

## Complete Configuration Example

```yaml
# HIPAA-aligned NornicDB configuration
database:
  encryption: aes-256
  encryption_provider: aws-kms
  encryption_aws_region: us-east-1
  encryption_aws_kms_key_id: "arn:aws:kms:us-east-1:123456789012:key/..."

server:
  tls:
    enabled: true
    cert_file: /etc/nornicdb/server.crt
    key_file: /etc/nornicdb/server.key
  bolt_tls_enabled: true

auth:
  enabled: true
  username: admin
  password: "${ADMIN_PASSWORD}"
  jwt_secret: "${NORNICDB_AUTH_JWT_SECRET}"
  token_expiry: 15m
  min_password_length: 12

compliance:
  audit_enabled: true
  audit_log_path: /var/log/nornicdb/audit.log
  audit_retention_days: 2555
```

Roles, per-database access, and per-database privileges are managed at runtime through `/auth/roles`, `/auth/access/databases`, and `/auth/access/privileges`. See [Per-Database RBAC](../security/per-database-rbac.md).

---

## See Also

- **[Encryption](encryption.md)** — Encryption at rest configuration
- **[RBAC](rbac.md)** — Role-based access control
- **[Audit Logging](audit-logging.md)** — Audit log configuration and queries
- **[GDPR Compliance](gdpr-compliance.md)** — EU data protection requirements
- **[SOC2 Compliance](soc2-compliance.md)** — Service organization controls
