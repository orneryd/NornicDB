# Durability and crash recovery

A successful write, a visible write, a flushed WAL record, and a synced file are different boundaries. Choose the required boundary before tuning throughput.

This guide describes persistent `nornicdb.Open` / `nornicdb serve` deployments. `Open("", cfg)` uses in-memory storage and has no restart durability. Direct `pkg/storage` callers must construct and close their own storage/WAL stack.

For memory planning, account for the [four read cache budgets per Badger engine](memory-management.md#badger-read-cache-budgets) separately from WAL buffers and snapshot work. Cache eviction affects later read costs and leaves committed data intact.

## Choose a write policy

| Policy | Configuration | Acknowledgement and failure boundary |
| --- | --- | --- |
| Default persistent | Async writes off; WAL `batch`, `100ms` | Transactions apply through WAL + Badger without write-behind. WAL sync is periodic, not per acknowledgement. |
| Strict persistent | `strict_durability: true` | Forces immediate WAL sync, enables Badger `SyncWrites`, and disables write-behind even if async writes were requested. |
| Opt-in buffered writes | Async writes on; strict off | Eligible implicit commits acknowledge before background Badger application. Buffered-commit records are flushed to the OS before acknowledgement; this is not a per-commit `fsync`. |
| WAL `none` | `wal_sync_mode: none`; strict off | WAL sync calls flush userspace buffers without syncing the WAL file. Recent writes can be lost. |

Strict mode is the supported configuration when writes must cross synchronous persistence boundaries. It cannot protect against failed hardware, a filesystem that does not honor sync, loss of the storage volume, or loss of encryption keys. Keep independent backups and test recovery.

```yaml
database:
  strict_durability: true
  async_writes_enabled: false
  wal_auto_compaction_enabled: true
```

Equivalent strict-mode environment setting:

```bash
export NORNICDB_STRICT_DURABILITY=true
```

### Handling a transaction log error

A commit can reach native storage before the logical WAL completion record is written. If that append fails, the server returns `Neo.DatabaseError.Transaction.TransactionLogError`. When the message identifies the transaction as **committed**, do not repeat the write. The error response may omit result rows even though the data is present.

Check available disk space and WAL health, then reconcile the operation using a stable application identifier. The log error code alone does not prove that every failed append committed. A separate failure of the native commit can still return `Neo.DatabaseError.Transaction.TransactionCommitFailed`.

### Transaction completion

- Explicit native transactions request a Badger sync after physical commit. The current commit tail logs a sync failure without rolling back the already committed transaction. A successful response alone does not prove that no storage error occurred; investigate `fsync failed after commit` warnings.
- Implicit transactions can coalesce sync work. An autocommit result or receipt is not an independent guarantee that every file was synced at that moment.
- The optional eventual query path reports HTTP `202 Accepted`, `X-NornicDB-Consistency: eventual`, and `optimistic` metadata. Other mutations can still use the transactional path when async writes are enabled. See [query consistency](configuration.md#async-write-settings).
- Once a semantic command is accepted into a log, cancellation or a client timeout does not necessarily discard it. Application/recovery may complete after the client stops waiting. Reconcile uncertain outcomes and use application idempotency keys before retrying writes.

Atomicity and MVCC visibility are separate from power-loss durability. See [Transactions](../user-guides/transactions.md).

## WAL sync settings

| Setting | Server default | Meaning |
| --- | --- | --- |
| `database.strict_durability` / `NORNICDB_STRICT_DURABILITY` | `false` | Forces immediate WAL sync and disables write-behind. |
| `database.wal_sync_mode` / `NORNICDB_WAL_SYNC_MODE` | `batch` | `batch`, `immediate`, or `none`. |
| `database.wal_sync_interval` / `NORNICDB_WAL_SYNC_INTERVAL` | `100ms` | Duration between batch-sync attempts. |
| `database.async_writes_enabled` / `NORNICDB_ASYNC_WRITES_ENABLED` | `false` | Enables the native buffer for eligible commits. |
| `database.async_flush_interval` / `NORNICDB_ASYNC_FLUSH_INTERVAL` | `auto` | Initial adaptive buffer rotation delay. A positive value also overrides the batch WAL interval when async batch mode is enabled. |

Ordinary batch appends flush the userspace WAL buffer; the background sync loop performs file syncs. Async batch mode may defer ordinary append flushes until a sync tick. The buffered-commit path explicitly flushes its full recovery record before acknowledgement even with that setting.

Automatic native buffer rotation starts at 50 ms and adapts between 5 ms and 1 s. Its delay and the WAL sync interval are different controls. Neither is a hard upper bound on acknowledged data loss or replay latency: scheduling, I/O stalls, errors, and write-path selection matter. There is no workload-independent throughput multiplier or recovery-time guarantee.

## Persistent files

| Artifact | Purpose |
| --- | --- |
| Badger files in the data directory | Current graph, dictionaries, schemas, MVCC metadata, counts, and system records. |
| `wal/wal.log`, `wal/segments/`, manifest and property-authority files | Recovery intent and retained mutation history. Keep the whole WAL directory together. |
| `snapshots/snapshot-*.json` | Recovery snapshots. Current automatic snapshots are binary streaming files despite the suffix. |
| `search/` | Search generations/checkpoints, with a readiness and rebuild lifecycle separate from graph commit completion. |
| `audit/audit.log`, `audit/audit.log.<UTC time>` | The [audit log](../compliance/audit-logging.md) and its closed files, unless `audit_log_path` names another place. Plain text, also with database encryption, and not part of a database backup. |
| Replication data directory | Cluster log/state; may be outside the graph data directory. |

Unencrypted WAL frames use format **6** (or **7** for spanned records). With database encryption enabled, WAL frames use authenticated formats **8** and **9**. Recovery snapshots use an authenticated envelope around the streaming snapshot format. The WAL, including retained segments and a separately configured replication WAL, and automatic snapshots are encrypted with the configured database key. Startup converts older plaintext WAL files and automatic snapshots before admitting traffic; a failed conversion stops startup without discarding a recovery record. Keep the password or key material available for replay and restore. Older binaries cannot read the encrypted formats.

An intact encrypted Badger store can start even if an already-encrypted retained snapshot is damaged. Startup does not use that snapshot or reauthenticate every retained encrypted snapshot; a rebuild that actually reads it must authenticate it and refuse an unusable recovery point. Plaintext snapshots being upgraded are still validated before conversion. Preserve damaged files for incident review rather than deleting them to make startup succeed.

The formats retain typed recovery payloads and completion markers. Authentication rejects modified encrypted frames and snapshots; it does not repair corruption or make arbitrary disk writes atomic. Native streaming backups and backup archives are separate artifacts and may expose plaintext even when the live database is encrypted; restrict and encrypt backup storage independently. Copies made before this upgrade, including filesystem backups, diagnostic WAL copies, and older upgrade archives, may still contain plaintext and need their own retention or disposal decision. See [Recovery format compatibility](recovery-format-compatibility.md) and [Backup and restore](backup-restore.md).

## Startup and recovery

1. Startup validates WAL format before opening or migrating storage. Supported historical formats require an authorized storage upgrade; unknown future formats fail validation.
2. With usable Badger storage, startup replays accepted semantic transactions and buffered commits before traffic. Persisted transaction identities prevent already applied commands from being applied as new writes.
3. A valid one-use clean-shutdown marker permits reuse of label and relationship counts and temporal indexes. It is consumed before service resumes. Every start reads the stored nodes and relationships once. In the same reading it compares each MVCC head with what is stored and with the version records from the head's own version on. Of older records it passes over the keys of at most 128 for each node or relationship and then goes to the place directly; what they contain is not decoded. After an unclean stop it also compares the counts and the label index. Only what is wrong is written again: a store without damage keeps every version number. Temporal indexes are built again after an unclean stop, in databases that have a temporal constraint.
4. A qualifying Badger corruption/open failure can trigger reconstruction from a valid snapshot and subsequent WAL entries, or sufficient WAL-only history. This is separate from ordinary accepted-commit replay.
5. Search services load compatible checkpoints or rebuild indexes. Graph recovery does not imply semantic search is warm.

Recovery orders snapshots by the sequence inside each file, not its modification time. It refuses a snapshot older than journal history already retired by compaction. Schema-capable snapshots include indexes and constraints; later schema changes and whole-namespace deletions replay from the WAL. Older healthy stores publish a new schema-capable baseline before serving traffic. A rebuild refuses an older or incomplete snapshot when it cannot prove those definitions will survive.

`NORNICDB_AUTO_RECOVER_ON_CORRUPTION` controls the corruption-rebuild attempt. The default uses corruption heuristics; explicit `true` requests an attempt for otherwise unmatched open errors, and `false` disables it. Encrypted reconstruction requires the original key and usable recovery artifacts. A wrong key stops startup before reconstruction.

Before moving the old store to `<dataDir>.corrupted-<timestamp>`, the server records the preservation path in `<dataDir>.recovery-pending`. The replacement directory receives a durable `recovery-manifest.json` before the sibling marker is retired. On a mount root, the in-directory manifest protects the move into a hidden preservation directory within the volume. Startup refuses an unfinished replacement even if the process died or the disk filled before a failure report could be written.

If startup reports an unfinished recovery, stop the server and keep both directories, all markers, and the external encryption credentials. Check free space. Restore a verified backup into a separate directory and validate its contents before switching over. If you must reconstruct from preserved snapshot and WAL files, work on a copy and account for the isolated stores under `prepared-databases/`, which may have already moved back to the replacement directory. Never delete the guard to serve a partial reconstruction.

Native restore writes `native-restore.marker`. Corruption recovery must not use an older snapshot/WAL history to overwrite restored state; a newer recovery snapshot is required for that boundary. See [Backup and restore](backup-restore.md).

## Shutdown and incidents

Stop traffic, let in-flight work finish, and call `DB.Close` or allow the server a graceful termination window. Close joins database-owned work and returns its retirement outcome. Forced termination can interrupt buffering, recovery, or index persistence; large stores may need a longer orchestrator termination timeout.

After a failed start or sync warning:

1. Stop restart loops. Preserve the complete data directory, matching WAL, search files, configuration, and external replication directory.
2. Record the binary version, error, disk space, mount type, and termination reason. Process termination and machine power failure are different failure models.
3. Diagnose using a copy. Do not delete or truncate WAL, sealed segments, dictionaries, or snapshots to make startup succeed.
4. Restore a verified backup to an isolated target if recovery cannot establish a valid store. Validate counts and application invariants before traffic.

See [WAL lifecycle](wal-compaction.md), [memory management](memory-management.md), and [troubleshooting](troubleshooting.md#data-integrity-recovery).

## Implementation reference

- [Server storage and durability options](../../pkg/nornicdb/db.go): `resolveDurabilityOptions`, startup replay, wrappers.
- [Native publication](../../pkg/storage/badger_transaction_publication.go): explicit sync and sync-error handling.
- [Buffered acknowledgement](../../pkg/storage/badger_write_behind.go) and [WAL append/sync](../../pkg/storage/wal.go).
- [Accepted commands](../../pkg/storage/wal_entity_commit.go) and [corruption recovery](../../pkg/nornicdb/storage_recovery.go).
- [Cluster acknowledgements](../user-guides/clustering.md#write-acknowledgment): local sync and replication policies are independent. A replica or quorum is not a backup.

## Compact WAL properties

Set `database.wal_compact_entity_properties: true` in YAML or set
`NORNICDB_WAL_COMPACT_ENTITY_PROPERTIES=true` before starting the server.
The default is false. This setting applies to the local database journals for
both shared and isolated stores. For eligible entity transactions, the writer
can reference an identical encoded property from an earlier image of the same
entity in that transaction. Resolving these property references requires
only the containing record. Managed vectors retain their existing recovery
anchor requirements.

Upgrade every binary that may replay or inspect these journals (including
recovery tools) before enabling the writer. Existing journals require no
migration. The new reader accepts both encodings, including when compact
writing is disabled. Turning it off changes future writes. Older binaries
cannot replay existing compact records. The portable transaction and
replication formats are unchanged.
