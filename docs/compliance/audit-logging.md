# Audit Logging

**audit trails for compliance and security monitoring.**

## Overview

NornicDB writes a local JSONL audit trail for security monitoring, rotates it
and removes files that are older than the retention you set. Operators must
protect and independently back up these files to meet their applicable
compliance requirements:

- **GDPR Art.30** - Records of processing activities
- **HIPAA §164.312(b)** - Audit controls
- **SOC2 CC7.2** - System monitoring
- **FISMA AU-2** - Audit events

## Features

-  Append-mode JSONL file (file permissions restrict local access)
-  Structured JSON format
-  Embedded Go callback for security alerts; native deployments use an external collector
-  Compliance reporting
-  Rotation by size and age, retention by age
-  User activity tracking
-  Data access logging

## Configuration

### Enable Audit Logging

Audit settings live under `compliance:`:

```yaml
# nornicdb.yaml
compliance:
  audit_enabled: true
  audit_log_path: "/var/log/nornicdb/audit.log" # default: <data_dir>/audit/audit.log
  audit_retention_days: 2555                      # default, about 7 years
```

The native server attaches the logger to authentication, protected HTTP route
admission, HTTP Cypher statements, and Bolt statements. Audit records contain
the actor, outcome, database and statement hash; they do not contain query
literals or parameters. A successful statement event means execution completed,
not that a surrounding explicit transaction later committed.
`NORNICDB_AUDIT_ENABLED=false` disables the log. Route the file to a SIEM for
alerting. A local file alone is not immutable or tamper evident.

### Where the file lies

Without a path the log is `<data_dir>/audit/audit.log`. The server logs the path
at every start (`audit log opened`). It opens the file before the storage: a path
that cannot be written ends the start at once, with an error that names the path
and the settings.

Builds of 1.5.6 before its release wrote `./logs/audit.log`, relative to the
folder the server was started in. If that file exists, can be written, and there
is no log in the data directory yet, the server goes on in it, so the log stays
in one piece. Otherwise it uses the data directory and logs a warning that names
the older file. To move, stop the server and move the file and its closed files
to `<data_dir>/audit/`.

> **Plan the space.** A statement takes about 350 bytes, reads included: 1,000
> statements per second make 30 GB a day. By default closed files are kept for
> seven years, on the volume of the data directory, and a full volume stops the
> database's own writes. On a busy server set `audit_retention_days`, or set
> `audit_log_path` to another volume and archive the closed files there.

### Code Example

```go
// Initialize audit logger
config := audit.DefaultConfig()
config.LogPath = "/var/log/nornicdb/audit.log"

logger, err := audit.NewLogger(config)
if err != nil {
    log.Fatal(err)
}
defer logger.Close()

// Set up security alerting
logger.SetAlertCallback(func(event audit.Event) {
    if event.Type == audit.EventSecurityAlert {
        sendSecurityAlert(event)
    }
})

// Attach to server
server.SetAuditLogger(logger)
```

## Event Types

### Authentication Events

| Event Type | Description |
|------------|-------------|
| `LOGIN` | Successful login |
| `LOGIN_FAILED` | Failed login attempt |
| `LOGOUT` | User logout |
| `PASSWORD_CHANGE` | Password changed |
| `ACCESS_DENIED` | Authorization failure |

### Data Events (GDPR Art.15)

| Event Type | Description |
|------------|-------------|
| `DATA_READ` | Data accessed |
| `DATA_CREATE` | Data created |
| `DATA_UPDATE` | Data modified |
| `DATA_DELETE` | Data deleted |
| `DATA_EXPORT` | Data exported |

### GDPR Rights Events

| Event Type | Description |
|------------|-------------|
| `ERASURE_REQUEST` | Right to be forgotten request |
| `ERASURE_COMPLETE` | Erasure completed |
| `EXPORT_REQUEST` | Data portability request |
| `CONSENT_GIVEN` | Consent recorded |
| `CONSENT_REVOKED` | Consent withdrawn |

### System Events

| Event Type | Description |
|------------|-------------|
| `CONFIG_CHANGE` | Configuration modified |
| `BACKUP` | Backup created |
| `RESTORE` | Backup restored |
| `SECURITY_ALERT` | Security event detected |

## Log Format

### JSON Structure

```json
{
  "id": "evt_abc123xyz",
  "timestamp": "2024-12-01T10:30:00.123Z",
  "type": "DATA_READ",
  "user_id": "usr_123",
  "username": "alice",
  "ip_address": "192.168.1.100",
  "user_agent": "Mozilla/5.0...",
  "resource": "node",
  "resource_id": "patient-456",
  "action": "READ",
  "success": true,
  "details": "PHI access",
  "session_id": "sess_789"
}
```

### Fields

| Field | Description | Required |
|-------|-------------|----------|
| `id` | Unique event ID | Yes |
| `timestamp` | ISO 8601 timestamp | Yes |
| `type` | Event type | Yes |
| `user_id` | User identifier | Yes |
| `username` | Human-readable name | No |
| `ip_address` | Client IP | Yes |
| `resource` | Object type accessed | For data events |
| `resource_id` | Object identifier | For data events |
| `action` | Operation performed | For data events |
| `success` | Operation result | Yes |
| `details` | Additional context | No |

## What is on the disk, and when

All lines go through one writer, in the order in which the events were logged,
so the lines of a session keep the order of its statements. All callers that wait
at a moment share one flush (`fsync`).

| Event | When it is on the disk |
|-------|------------------------|
| Sign-ins and refused sign-ins, sign-outs, password changes, token and passkey events | Before the client has its answer |
| `ACCESS_DENIED`, changes of users, roles and rights | Before the client has its answer |
| Erasure, export, consent, deletions by the retention manager | Before the client has its answer |
| Every event type that raises an alert (`AlertOnEvents` of the Go package) | Before the alert is raised |
| Statements over HTTP and Bolt (`statement_read`, `statement_write`) and `HTTP_ACCESS` of admitted requests | Within about 100 ms; the statement does not wait |
| The same with `strict_durability: true` or `wal_sync_mode: immediate`: `statement_write`, and `HTTP_ACCESS` other than GET, HEAD and OPTIONS | Before the client learns that its change is stored |

By default a commit itself reaches the disk within 100 ms (see
[Durability](../operations/durability.md)), so a statement's line is about as
durable as the change it describes. Where a commit is on the disk before its
answer, its line is too. Over Bolt a client learns of a commit with the summary
of its result or the answer to `COMMIT`; the answer to `RUN` alone can come
before the line.

What can be lost:

| Case | Lost |
|------|------|
| Orderly stop | Nothing |
| Killed process | Lines of events that do not wait and were not yet written: normally less than a millisecond, at most the time of a running flush |
| Power cut or crash of the operating system | Lines of events that do not wait, of about the last 100 ms and the running flush |
| Full disk, or a file that cannot be written | The events while it lasts, see below |

**Slow disk.** At most 8 MiB of lines wait in memory. At that limit statements
wait for the disk; no line is dropped for lack of room.

**Failed write.** An event that cannot be written or flushed is lost, and the log
goes on with the next one. The server does not stop, and a statement keeps its
answer. The server logs `audit log cannot be written` at once and then at most
every 10 seconds, and `audit log is written again` once it has worked for 10
seconds. The metric `nornicdb_audit_events_lost_total` counts every lost event;
alert on any increase. An incomplete line is ended, so only that line is
unreadable. When the server stops it reports the total as an error.

## Compliance Reporting

### Generate Reports

```go
// Create audit reader
reader := audit.NewReader(config.LogPath)

// Generate compliance report
report, err := reader.GenerateComplianceReport(
    time.Now().AddDate(0, -1, 0), // Start: 1 month ago
    time.Now(),                    // End: now
    "Monthly Compliance Report",
)

fmt.Printf("Total events: %d\n", report.TotalEvents)
fmt.Printf("Failed logins: %d\n", report.FailedLogins)
fmt.Printf("Data accesses: %d\n", report.DataAccesses)
fmt.Printf("GDPR requests: %d\n", report.GDPRRequests)
```

### Searching Audit Logs

`audit.Reader` reads the current and all closed files, oldest first, and skips
lines that are not whole. With standard tooling such as `jq`, `grep`, or your
log-aggregation pipeline, name the closed files too (`audit.log*`):

```bash
# Generate compliance report (last month)
jq -c 'select(.timestamp >= "2024-11-01" and .timestamp < "2024-12-01")' \
  /var/log/nornicdb/audit.log*

# Export for external analysis (CSV)
jq -r '[.timestamp, .type, .username, .ip_address, .success] | @csv' \
  /var/log/nornicdb/audit.log* > audit-november.csv

# Search for specific events
jq -c 'select(.username == "alice" and .type == "LOGIN_FAILED")' \
  /var/log/nornicdb/audit.log*
```

## Security Alerting

### Configure Alerts

```go
logger.SetAlertCallback(func(event audit.Event) {
    switch event.Type {
    case audit.EventLoginFailed:
        if getFailedLoginCount(event.IPAddress) >= 5 {
            sendSlackAlert("Multiple failed logins from " + event.IPAddress)
        }
    case audit.EventSecurityAlert:
        sendPagerDutyAlert(event)
    case audit.EventErasureRequest:
        notifyDPO(event) // Notify Data Protection Officer
    }
})
```

### Alert Conditions

| Condition | Default Threshold | Action |
|-----------|-------------------|--------|
| Failed logins | 5 in 15 minutes | Alert + lockout |
| Unusual data access | N/A | Alert |
| Config changes | Any | Alert |
| GDPR requests | Any | Notify DPO |

## Log Rotation

### Rotation and retention

The server closes the current file before it would exceed 100 MB, and with the
first event that comes 24 hours after the file's first line. The closed file is
flushed and renamed to the log's name with the UTC time of the rotation, for
example `audit.log.20261224T080000.000000000Z`, and a new file is begun. No line
is split or lost. If the rename is refused, for example because only the file and
not its folder can be written, the log goes on in the same file, the server logs
a warning, and it tries again an hour later.

With the first event after a start, and then once a day, closed files whose last
line is older than `audit_retention_days` are removed. Only files with exactly
this form of name are touched. The current file is never removed.

There is no public setting for size and age. Embedders of `pkg/audit` set
`RotationSize`, `RotationInterval` and `RetentionDays` of `audit.Config`; 0
switches each of them off. `SyncWrites: false` switches the flush off for all
events, and `SyncChanges` makes changing statements wait for it.

### Collectors and archives

Follow the file by its name, not by its handle (`tail -F`, or the equivalent of
your collector). A second rotation service is not needed. Closed files do not
change any more, so they can be compressed or moved at any time; a file with
another name is then yours to keep or remove:

```bash
# Archive logs older than a date
find /var/log/nornicdb -name 'audit.log.*' -newermt "2023-01-01" ! -newermt "2024-01-01" \
  -print0 | tar -czvf archive-2023.tar.gz --null -T -
```

## Retention Management

### GDPR Requirements
- Keep logs as long as necessary for purpose
- Delete when no longer needed

### HIPAA Requirements
- Minimum 6 years retention
- Recommend 7+ years

### SOC2 Requirements
- 7 years recommended

```yaml
compliance:
  audit_retention_days: 2190 # closed files are removed after 6 years
```

A value of 0 counts as not set and leaves the default of 2555 days.

Set the retention period according to your organization's requirements. Verify deletion and archiving separately.

## Integration

Use a log forwarder to route the configured audit log to Syslog, Elasticsearch or Splunk. Set destination addresses, indexes and credentials in the forwarder. NornicDB does not read an `audit` YAML section for these integrations.

## Best Practices

### DO:
- Enable audit logging in production
- Set up alerting for security events
- Regularly review audit logs
- Keep logs for compliance period
- Encrypt log files at rest

### DON'T:
- Disable audit logging
- Delete logs before retention period
- Log sensitive data in details field
- Ignore security alerts

## See Also

- **[RBAC](rbac.md)** - Access control
- **[Encryption](encryption.md)** - Data protection
- **[HIPAA Compliance](hipaa-compliance.md)** - Healthcare requirements
- **[GDPR Compliance](gdpr-compliance.md)** - EU data protection

