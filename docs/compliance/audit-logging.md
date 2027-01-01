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
  audit_retention_days: 2555                      # default; 7 calendar years are up to 2557 days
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
that cannot be opened for writing ends the start before the storage is opened,
with an error that names the path and the settings. Opening does not prove that
the disk has room; a full disk shows with the first event, see below. The server
must also be allowed to list the log's folder, because it looks for closed files
there; otherwise the start ends with an error that names the folder. This also holds
for a folder `./logs` that the server may write but not list, even if no audit log is
in it (see below for this folder).

A path belongs to one server. Two servers that write the same file are not
supported. Links in the path are followed when the log is opened, as the system
follows them. A link that is moved to another file while the server runs is not
supported: the server goes on in the file it found at its start.

Builds of 1.5.6 before its release wrote `./logs/audit.log`, relative to the
folder the server was started in. If there is a log at that place, even if only
closed files of it, the server can write there, and there is no log in the data
directory yet, it goes on there, so the log stays in one piece. Otherwise it uses
the data directory and logs a warning that names the older place. To move, stop
the server and move the file and its closed files to `<data_dir>/audit/`.

> **Plan the space.** A statement takes about 350 bytes, reads included: 1,000
> statements per second make 30 GB a day. By default closed files are kept for
> 2555 days, on the volume of the data directory, and a full volume stops the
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

Whether a line is on the disk before the client has its answer depends only on
what the event may change. It is the same for HTTP and Bolt:

| The event | By default | With `strict_durability: true` or `wal_sync_mode: immediate` |
|-----------|------------|------------------------------------------------------------------|
| Sign-ins and refused sign-ins, sign-outs, `ACCESS_DENIED`, tokens, passkeys, erasure, export, consent, deletions by the retention manager, and every event that raises an alert (`AlertOnEvents` of the Go package) | before the answer | before the answer |
| Statements that have changed users, roles, rights, databases, aliases, stored procedures or policies, have paused or resumed automatic embedding, or have terminated a transaction | before the answer | before the answer |
| Statements that have changed data, indexes, constraints or types | within about 100 ms | before the answer |
| Statements that have changed nothing | within about 100 ms | within about 100 ms |
| Requests that may change users, roles, rights, databases, settings, retention, profiles, policies, backups or the pause of automatic embedding, and requests that can run tools or statements without a line for each: `/mcp`, `/mcp/tools/call`, also with a database in the path, `/graphql`, `/api/bifrost/chat/completions`, `/v1/chat/completions` | before the answer | before the answer |
| Other requests that may change data, for example `/api/bifrost/workspace` and `/api/bifrost/conversations` | within about 100 ms | before the answer |
| Requests that read, for example the lists of tools and models, `/api/bifrost/status`, `/api/bifrost/autocomplete` and `/graphql/playground`, and requests that run statements (each statement has its own line) | within about 100 ms | within about 100 ms |

**What a statement has changed is observed while it runs,** and not guessed from its
text or from the mode a procedure declares: its transactions report what they
committed, and the owners of databases, users, rights, procedures and policies report
what they accepted. The statements that a procedure runs count for the statement
that called it. So `CREATE DATABASE ... IF NOT EXISTS` for a database that exists has
changed nothing, and `CALL apoc.cypher.run(...)` has changed what its text changed. In
an explicit transaction a statement has changed something as soon as the transaction
holds it. A statement that fails has changed only what was committed before, for
example by earlier batches of `CALL ... IN TRANSACTIONS`. A `SET` counts also when
the value stays the same, because it is a write for the store too.

There is one exception, where nobody knows what was changed: if a stored procedure
that declares `READ` runs dynamic text and that text fails, the statement counts as a
change if the text can write, although it may have changed nothing. Too much is
waited for then, never too little.

Settings that a procedure
changes only in memory, such as those of the query statistics, count as nothing.

What a request may change is declared where its route is registered, for all methods
of the route, so `GET /auth/roles` waits as `POST /auth/roles` does.

**The line of a statement is written once, when it is known how the statement
ended,** and "the answer" is the one that tells the client. For HTTP that is the
response, and for Bolt mostly the answer to `RUN`. Bolt can send the rows of a large
result while the statement still produces them. The success of `RUN` and the first
rows then only mean that it has started, and it can still fail. The line is on the
disk before the answer that ends the result: the success or failure of the last
`PULL` or `DISCARD`, or the answer to what the client sends instead. If the client
resets the connection or leaves before the statement has ended, the line says that
it failed. A server that is killed while such a statement runs leaves no line of it.

By default a commit itself reaches the disk within 100 ms (see
[Durability](../operations/durability.md)), so the line of a change is about as
durable as the change. With one of the two settings, which put every commit on the
disk before its answer, the lines of its changes are there too.

By default there is one exception to "about as durable": the `COMMIT` of an
explicit transaction may flush the store before its answer, while the lines of
its statements follow within about 100 ms. A power cut in between leaves the
change without its lines.

A statement that has changed something is logged as `DATA_UPDATE` with the action
`statement_write`, every other as `DATA_READ` with `statement_read`.

What can be lost:

| Case | Lost |
|------|------|
| Orderly stop | Nothing |
| Killed process | Lines of events that do not wait and were not yet written: those of about the last 5 ms, during a flush also those of its time |
| Power cut or crash of the operating system | Lines of events that do not wait, of about the last 100 ms and the running flush |
| Full disk, or a file that cannot be written | The events while it lasts, see below |

**Slow disk.** At most 8 MiB of lines are in memory, those being written
included. A statement whose line does not fit waits for the disk; no line is
dropped for lack of room. Only a single line that is larger than 8 MiB exceeds
the limit, and it is taken when no other line is in memory.

**Failed write.** An event that cannot be written is lost, one that cannot be
flushed may be, and the log goes on with the next one. The server does not stop, and a statement keeps its
answer. The log itself reports `audit log cannot be written or flushed` at once
and then at most every 10 seconds, and `audit log is written again` once it has
worked for 10 seconds. Where a caller waits, it reports its own error as well: one
for each sign-in and for each Bolt statement that waits. The metric
`nornicdb_audit_events_lost_total` counts every event whose line could not be
written, or not be flushed, so that nobody knows whether it is on the disk; alert
on any increase. An incomplete line is ended, so only that line is unreadable.
When the server stops it reports the total as an error.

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
fmt.Printf("Erasures: %d\n", report.ErasureRequests)
```

### Searching Audit Logs

`audit.Reader` reads the current and all closed files, oldest first, and skips
lines that are not whole. With standard tooling such as `jq`, `grep`, or your
log-aggregation pipeline, name the closed files too. The pattern `audit.log*` also
finds files that you have compressed beside them; keep those in another folder:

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

The server closes the current file before it would exceed 100 MiB, and with the
first event that comes 24 hours after the file's first line. The closed file is
flushed and renamed to the log's name with the UTC time of its last line, for
example `audit.log.20261224T080000.000000000Z`, and a new file with the same
access rights is begun. No line is split or lost. If the rename is refused, for example because only the file and
not its folder can be written, the log goes on in the same file, the server logs
a warning, and it tries again an hour later. The names of closed files grow also
when the clock is set back.

The rename is one step that never replaces a file, so a closed file is complete as
soon as it can be seen, and a collector may take it at once. Some network file
systems and older ones have no such rename: there the server looks first whether the
name is free, and only a file that takes exactly this name, with its time, between
the look and the rename would be replaced. If a rename is refused, the log goes on
in the same file.

The time in the name is that of the last line that has one, looked for in the last
1 MiB of the file, or else the time of the file's last change. A closed file that
somebody puts back while the server runs is not counted before the next start, so
newer files can get earlier names until then.

With the first event after a start, and then once a day, closed files whose last
line is older than `audit_retention_days` are removed. Only files with exactly
this form of name are touched. The current file is never removed.

There is no public setting for size and age. Embedders of `pkg/audit` set
`RotationSize`, `RotationInterval` and `RetentionDays` of `audit.Config`; 0
switches each of them off. `SyncWrites: false` switches the flush off for all
events: an event that would wait for the flush then waits until its line is
written, and the others do not wait. `SyncChanges` makes changes of data and schema
wait too.

### Collectors and archives

Follow the file by its name, not by its handle (`tail -F`, or the equivalent of
your collector). A second rotation service is not needed. If another program
moves, replaces or removes the current file all the same, the server notices it
with the next lines, goes on at the log's path and logs a warning; `audit.Reader`
does not find lines in files that were given other names. Closed files do not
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
  audit_retention_days: 2192 # six calendar years with two leap days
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

