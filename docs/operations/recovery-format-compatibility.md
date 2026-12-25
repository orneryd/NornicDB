# Recovery format compatibility

Recovery records preserve node and relationship timestamps, embedding metadata,
inline vectors, visibility flags, relationship confidence, and exact integer
property values. Client-facing node and relationship JSON is unchanged.

Unencrypted WAL framing is format 6 (7 for spanned records). Database encryption uses authenticated WAL formats 8 and 9 and an authenticated envelope around `NDS2` version 3 recovery snapshots. These are format identifiers, independent of the application release label and the named V4 storage-upgrade arm. Record the binary/build commit and required encryption material with backups. For operating policy, see [durability](durability.md), [WAL lifecycle](wal-compaction.md), and [backup/restore](backup-restore.md).

## Write-ahead logs

### Current backup and restore boundary

Current buffered-commit WAL payloads use the typed MessagePack
recovery codec and may be compressed. Semantic entity transactions also use
MessagePack. They preserve arbitrary Badger key bytes that JSON cannot represent
losslessly. The WAL change does not change existing Badger keys or require a
separate Badger storage-version bump; it is included in the existing V4 upgrade
arm.

Before upgrading, make and verify a backup of the database and its matching WAL.
Start the matching current binary with `--upgrade-storage` to authorize the storage upgrade. The V4
startup migration validates and converts supported older WAL frames, including
retained segments, to the current framing. It replays acknowledged buffered
writes before transforming the V4 catalog. Historical semantic transaction
payloads are converted to MessagePack, including those in the replication WAL.
Historical replication direct, bulk, and prefix commands are also converted;
retired or unknown command kinds stop the upgrade instead of being discarded.
Other historical recovery payloads retain their existing representation. Old
JSON cannot reconstruct physical key bytes that an older writer already
replaced, so an ambiguous record is rejected instead of silently applied.

Some older embedded Cypher writers acknowledged graph changes while leaving
only transaction begin/commit markers after the last snapshot. A successful
upgrade now publishes a fresh snapshot of the migrated store before serving
traffic, even when automatic WAL compaction is disabled. The durable
`.historical-recovery-baseline-pending` marker makes an interrupted upgrade
retry that snapshot. If the primary store cannot open while the marker is
pending, automatic snapshot-and-WAL rebuilding is refused because those older
artifacts may omit acknowledged changes.

If the historical primary is damaged before the first successful upgrade,
the embedded API reports a `StoreUnavailableError` in the `inspect` phase for
suspected corruption. The underlying open error is available through
`errors.Unwrap`. A permissions or locking error can also prevent startup.
Resolve access problems before treating the files as damaged.

In particular, a historical journal can record a transaction count and commit
without the property values written after the snapshot. If Badger's `MANIFEST`
is damaged, surviving SST files alone cannot establish which tables were
live. Rebuilding from all tables could bring back deleted records. A successful
open of a partial reconstruction would give clients an incorrect view of
acknowledged writes.

1. Stop writers and preserve the original directory, including the pending
   marker, snapshots and WAL. Do not delete the marker or combine files from
   different copies.
2. Restore a complete verified backup into a separate directory. Confirm
   its recovery point covers the acknowledged writes you need. An older
   backup can only recover its own state.
3. Retry the authorized upgrade on that copy. Verify the expected data and
   schema before switching clients to it. If no complete copy exists, keep
   the original offline. Replaying transaction boundaries cannot reconstruct
   missing values.

This extra baseline applies to stores that support automatic snapshot-and-WAL
rebuilding. Encrypted stores retain their existing upgrade behavior because
automatic corruption rebuilding is disabled for them.

The migration first stages and syncs the original WAL and every converted file.
Only after conversion succeeds does it publish the protected `wal.before-v4-v6`
copy, before replacing any active files. Validation, backup-copy and conversion
failures leave the source unchanged and remove their own temporary directories;
they do not publish a new backup. Failures after publication retain that backup
so a restart can resume safely. After a successful storage upgrade it is retained as
`wal.pre-v4-<id>` beside the active WAL. It may contain unencrypted application
data and credentials: protect it like the original database and remove it only
after the upgrade and independent backup have been verified. If the upgrade is
interrupted, restart with `--upgrade-storage` to resume it. Unsupported future
formats and corrupt records are rejected; a partial final frame in the active
WAL is handled as a torn tail. Retained segments are validated strictly.

The authorized upgrade also converts an existing replication WAL, including
when the database starts in standalone mode, and retains
`replication/wal.before-v4-v6` as the original copy. If replication used a
custom `NORNICDB_CLUSTER_DATA_DIR`, keep that setting pointed at the same
directory during the upgrade. Protect the copy along with the database backup.

Older binaries cannot read the new WAL frames. For rollback, restore the
pre-upgrade database backup and its matching old WAL together; do not mix files
from different database backups. Standalone current-version WAL readers accept
current frames only, so use the matching old binary to inspect an unconverted
archive.

### Change-capture decisions during replay

New semantic commit WAL records include the capture mode admitted for that
commit (OFF, DIFF or FULL). Recovery applies that decision even if a catalog
option change was journaled but had not reached the database before the crash.
An OFF decision is explicit; it cannot become enabled merely because the
reopened database has a newer option.

The decision is optional metadata in the existing WAL record map. WAL framing,
semantic transaction payloads, Badger keys, stored entity payloads and the
storage version are unchanged; no database migration is required. Records
written before this field existed retain their previous recovery behavior:
the persisted capture mode available at recovery is used. Their original
admitted mode cannot be reconstructed from a record that never stored it.
After replay, startup loads the recovered catalog options for new statements.
Go embedders constructing `EntityTransactionEnvelope` must use keyed literals;
the envelope now also carries an internal replay decision. Exported function
signatures are unchanged.

### Persisted relationship-search vectors

Relationship-search snapshots are separate files under
`<data>/search/<database>/`, either directly in that directory or in its
`CURRENT` generation. They currently use MessagePack: vector values are binary
arrays of little-endian IEEE-754 float32 bits, and source hashes and chunk spans
are retained. The change does not rewrite Badger keys or node and relationship
payloads and does not add another Badger storage version.

Back up the data directory, including its search directory, before upgrading.
When started with `--upgrade-storage`, the database converts each active gob
relationship snapshot after acquiring the storage lock and before starting a
search service. A snapshot is written to a separate file, synced and renamed;
if the final directory sync fails, retry the authorized startup. An old snapshot
encountered without the flag stops startup instead of being silently replaced.
A snapshot whose content is damaged does not: it holds derived data, so the server
logs it and embeds the relationships again. An error of the disk while the file is
read still ends the startup. With `persist_search_indexes` off, snapshots are not
converted, and an unencrypted database does not read them. An encrypted database
still reads the first bytes of all saved search files at every start and removes
those an earlier version left unencrypted. Retired search generations remain subject to the
existing generation cleanup policy. Format-1 snapshots lack chunk spans; as
before, the service rebuilds their embeddings after conversion.

Older binaries cannot read the converted relationship snapshots. For rollback,
restore the pre-upgrade search files together with the matching database and
WAL backup. A separately restored old search directory must be upgraded again.
Standalone Go `search.Service` users can call
`search.UpgradeRelationshipSnapshot(path, true, nil)` on the snapshot file
while no service is using it; the service reports an upgrade-required error
instead of overwriting an intact gob snapshot.

### v1.4.3 recovery records

The v1.4.3 entity WAL payload used JSON fields plus a base64
`_nornicdb_data` sidecar with the typed storage representation. The V4 upgrade
retains those historical payload bytes inside converted frames.

Legacy JSON recovery keeps numeric lexemes before interpreting property values,
including nested lists/maps and buffered-commit operations. Integer lexemes become
`int64`, or `uint64` when a larger nonnegative value fits that range; fractional
and exponent lexemes become `float64`. Values outside those integer ranges are
rejected rather than rounded. This preserves `9007199254740993` exactly, but old
JSON cannot reveal whether an integer-looking value originally came from a Go
integer or an integral float. The typed representation retains that distinction.
The same reader is used by legacy JSON and version 1 snapshot frames.

Older binaries ignore the sidecar and recover their previous JSON projection.
They consequently lose the same internal metadata and integer precision that
older recovery already lost. This is baseline readability, not a lossless
rollback guarantee. Do not downgrade a database that requires those fields;
restore a pre-upgrade backup or export through a compatible application route.
That historical sidecar duplicated publicly visible properties on disk. An
older startup repair may treat an unsupported WAL version as a corrupt tail,
so keep the original files and use the binary that wrote them.

## Snapshots

Replication adapter snapshots are a separate format from the database
snapshots described below. The current adapter writes and reads MessagePack.
For a caller-owned replication snapshot written by an older adapter, use
`replication.TranscodeV4ReplicationSnapshot(oldReader, newWriter)` before
calling `RestoreSnapshot`. Write to a new file, sync and verify that file, and
retain the old snapshot and matching WAL until the restore has been verified.
The converter reports invalid or trailing data without writing a result;
current replication snapshot reads do not automatically fall back to gob.
Replication properties may be nested at most 1,024 levels. Deeper values are
rejected before a command is published to the replication WAL.

Both `SaveSnapshot` and `WriteSnapshot` now write framed `NDS2` version 3
snapshots. Entity and schema frames contain typed storage records; framing, checksums, and
completion counts detect truncation and corruption. Materialized snapshots
preserve their collection timestamp and version in the completion frame.
`LoadSnapshot` and streaming recovery accept legacy JSON snapshots and `NDS2`
version 1 snapshots as well as versions 2 and 3.

Older streaming readers reject version 3 before visiting any entities. Older
materialized JSON readers also reject it. Keep a pre-upgrade snapshot and its
matching WAL before upgrading; an old binary cannot restore a new version 3
snapshot. On first opening an older persistent store, NornicDB publishes a
schema-capable recovery baseline before serving traffic. If that baseline is
pending and the primary store is damaged, startup refuses automatic rebuild
from old snapshots that could silently omit constraints or indexes.

Materialized and streaming snapshots accept framing lengths up to `uint32`
(4 GiB minus 1 byte per encoded entity). `WriteSnapshot` and `ReadSnapshot` use
that same default bound; `SnapshotOptions.MaxRecordBytes` can lower it. Large
file payloads are read progressively rather than preallocating a claimed length
from an untrusted header. Encoding still requires memory for the entity record.

Snapshot framing does not raise the destination engine’s per-value capacity.
The ordinary server and full admin import select the 256 MiB disk profile;
the balanced embedded profile allows 128 MiB and low-memory allows 32 MiB per
encoded stored value. Restoring a larger accepted value into a smaller-capacity
engine fails rather than truncating it. See [admin value capacity](admin-tool.md#value-capacity).

Snapshot identifiers use the established `database:local-id` representation.
An ID containing a colon is treated as qualified, not as a bare default-database
ID; bare IDs without colons use the configured default database on restore.
Callers constructing snapshots must qualify local IDs that themselves contain
colons. This preserves existing snapshot qualification semantics.

Streaming snapshot export reads each node with the managed vectors its reads
return: a vector kept beside the node's body is fetched and exported, so a
rebuild from that snapshot holds the store's vectors instead of an older inline
image or none. The codec does not change the snapshot bytes beyond the vectors
the enumeration now supplies. A node whose body flags separate storage but
carries no vector to export still clears the flag, and its metadata no longer
advertises unavailable embeddings. Inline vectors and unrelated metadata remain
intact; the source node is unchanged. Reading each node's sidecar vectors makes
an automatic snapshot larger than the embedding-free enumeration it replaces.

## Local validation

Go callers reading individual WAL files use `storage.ReadWALEntries(ctx, path,
logger)`, passing `nil` to discard diagnostics. This replaces the former
one-argument `ReadWALEntries` and separate `ReadWALEntriesWithLogger` entry
points; migrate callers when updating to this release. Use
`storage.ReadWALEntriesAfter(ctx, path, sequence, storage.WALReadFile)` for one file
or `storage.WALReadDirectory` for its active WAL and retained segments; this
replaces the separate `ReadWALEntriesAfterFromDir` operation.

All WAL read and recovery Go APIs now take `context.Context` first. Migrate
`ReadWALEntries`, `ReadWALEntriesAfter`, `ReadWALEntriesFromDir`,
`VisitWALEntriesAfterFromDir`, `ReadWALEntriesRangeFromDir`,
`FindWALEntriesByTxID`, `RecoverIntoEngine`, `RecoverWithTransactions`,
`RecoverFromWAL`, `RecoverFromWALWithLogger`, `RecoverFromWALWithResult`,
`ReplayWALEntry`, `UndoWALEntry`, and `WAL.ManageSnapshot` callers. Snapshot
readers `ReadSnapshot` and `LoadSnapshot` also take the context first;
`SnapshotVisitor.VisitNode` and `VisitEdge` receive it before the entity.
The old signatures have no compatibility adapters.

Pass the existing request or job context. WAL read diagnostics retain its
values, including trace identity; this does not introduce cancellation polling
into the WAL file reader. Replay and recovery detach request cancellation with
`context.WithoutCancel` while retaining values, because restoring acknowledged
data and compensation must finish. Engine startup continues to use the engine's
existing lifetime. Visitor callbacks receive the context explicitly rather than
retaining a context field. Existing Go consumers must rebuild. This API migration
does not change WAL/snapshot bytes, Badger keys, entity payloads, or storage version.

Recovery tests exercise exact types and metadata, redo/undo, checksums and
truncated snapshots. Validate a backup and its matching WAL with the version
that produced them before relying on them for recovery.

The following historical `BenchmarkRecoveryCodecDocFixture` measurements
compare v1.4.3 JSON and its sidecar on a small Doc fixture with nested integer
properties, two 2D vectors, metadata, and timestamps. They are not current-runtime
measurements or database-wide memory and throughput figures.

On Apple M2 Max, Go 1.26.6, `GOMAXPROCS=2`, the Doc fixture grows from
115 to 601 wire bytes (+423%); encode allocations grow from 464 to 4,337 B/op,
and decode allocations from 1,312 to 2,952 B/op. A retained 2,000-entity batch
measured about 944 versus 1,767 heap bytes per entity (+87%, GC-based estimate).
These increases exceed the usual memory budget and are explicitly justified
here by restoring previously omitted timestamps, vectors, metadata and flags,
plus exact integer properties in that historical release. The tiny
metadata-heavy fixture exaggerates fixed overhead.
These are storage/allocation measurements, not latency improvement claims.

### Managed-vector journal references

The local journal may contain complete `managed_vector_anchor` records and
semantic version-7 updates that reference their exact vector images. Anchors use
the existing multi-frame encoding even in standard mode. Ordinary transaction
and replication limits remain unchanged; portable replication records stay at
semantic version 3. Older binaries that do not understand these records cannot
read this journal. Restore with a build that supports the record version. This
changes journal records, not Badger keys, stored node payloads, or the storage
version.

In v1.5.6, an embedding acknowledgement writes one complete recoverable image
before returning success. A later property edit can reference that image, so it
does not write the unchanged vectors again. A completed snapshot covers its
unchanged nodes across later edits and unrelated embedding acknowledgements,
including acknowledgements racing snapshot creation. An acknowledgement of the
same node requires a new image. Snapshot retirement keeps the retained WAL
bounded. A segment-count limit keeps that many snapshot-covered segments in
addition to segments with records newer than the snapshot cut; damaged covered
segments are never retired on a partial read. The first complete image is still
required for journal-only recovery when no completed snapshot covers it.

New anchor records carry a fixed-size proof that the WAL reader restores on
reopen without decoding their vectors during the startup scan. Existing version
1 anchor records remain readable and may be re-anchored on a later edit. No
Badger or WAL migration is required when upgrading; older binaries are not
expected to read new version 2 anchor records.
