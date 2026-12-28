# WAL snapshots, compaction, and retention

The application WAL records recovery intent. Compaction persists a snapshot before removing history it covers. It does not replace a backup or select acknowledgement sync policy; see [Durability](durability.md).

## Server configuration

```yaml
database:
  wal_auto_compaction_enabled: true
  wal_snapshot_interval: 300000 # integer milliseconds: five minutes
  wal_snapshot_retention_max_count: 3
  wal_snapshot_retention_max_age: "0s"
  wal_retention_max_segments: 0
  wal_retention_max_age: "0s"
```

| Environment setting | Default | Effect |
| --- | --- | --- |
| `NORNICDB_WAL_AUTO_COMPACTION_ENABLED` | `true` | Enable periodic snapshot/compaction checks. |
| `NORNICDB_WAL_SNAPSHOT_INTERVAL` | `300000` | Milliseconds between two checks whether [enough has changed](#when-a-snapshot-is-written) for a new snapshot. |
| `NORNICDB_WAL_SNAPSHOT_RETENTION_MAX_COUNT` | Storage default: 3 | Snapshot file count. Server value 0 leaves the storage default in effect. |
| `NORNICDB_WAL_SNAPSHOT_RETENTION_MAX_AGE` | `0s` | Snapshot age limit; 0 disables age pruning. |
| `NORNICDB_WAL_RETENTION_MAX_SEGMENTS` | `0` | Covered sealed-segment count limit when retention is enabled. |
| `NORNICDB_WAL_RETENTION_MAX_AGE` | `0s` | Covered sealed-segment age limit when retention is enabled. |
| `NORNICDB_WAL_LEDGER_RETENTION_DEFAULTS` | `false` | With both segment limits unset, opt in to 24 segments and seven days. |

The server uses `<dataDir>/wal` and `<dataDir>/snapshots`. `wal_dir`, `wal_snapshot_dir`, `wal_batch_sync_interval`, `wal_max_file_size`, and `wal_max_entries` are not server YAML knobs. Direct `storage.WALConfig` callers have additional controls: its default snapshot interval is one hour, overridden to five minutes by the server.

## When a snapshot is written

A recovery snapshot is a copy of the whole store. It is there for a store whose files are damaged: a rebuild starts from it and replays the journal behind it. An ordinary start, also after a crash, only reads the headers of the snapshots. Each snapshot allows the journal before it to go. The amount that has changed therefore decides when the next one is written, not the clock.

At every check the store looks for its recovery point: the snapshot with the highest journal sequence that can be read to its end, that no retired part of the journal has left behind, and that is not older than the last native restore. A snapshot from before the last start is read completely once for this. A rebuild asks the same question and reads it as well. Without one, or with a damaged journal behind it, a store that has been written to or restored gets a snapshot at once, whether something has changed or not. Otherwise it gets the next one when something has changed since that snapshot and one of these is true:

- The journal behind it has reached half its size, and at least 8 MiB.
- That journal holds as many COMMITs as the store has nodes and relationships, but at least 10,000 and at most 1,000,000. A start checks every COMMIT, so many small ones count by their number. A COMMIT counts once, however many nodes it changes; a large one counts by its bytes. A node that is changed in a hundred COMMITs counts a hundred times. Storing the embeddings of a node counts as one more.
- It is at least 24 hours old.

So a large store that is written to is copied after a good part of it has changed. Every store decides for itself: the shared one and each isolated database. A restart after an orderly stop changes nothing about the decision. After a crash or a kill the first check writes a snapshot in any case: in a power loss the store can keep a write whose journal record has not reached the disk, and only a new copy has it. These are thresholds, not limits, and nothing refuses a write because the journal is long. A check can come later than the moment a threshold is reached, and writes go on while the snapshot is written: the journal is then longer than the threshold. With a shorter interval the store finds out sooner, and so it can write more snapshots when it changes completely within one interval. To have a snapshot at a time of your choice, use an ordinary [backup](backup-restore.md).

Plan the disk space for the snapshots that are kept (three by default), one more while it is being written, and a journal of half a snapshot plus what is written during one interval and one snapshot. Covered journal files that you keep with the retention settings come on top. A start reads this journal as well. On the machine it was measured on, 50,000 small COMMITs added about 5 seconds to a start.

## When something fails

The log says `wal auto-compaction failed` with the reason, at most once for each check.

- **The snapshot cannot be written,** for example on a full disk. It stays due and is tried again at the next check. The journal keeps every change and grows until one succeeds.
- **The snapshot is written, but the journal cannot be shortened.** The next check repeats only this step. It writes no second snapshot for it. But the file may have been damaged in the meantime, or its name may not have reached the disk. So the check first reads the snapshot from its first record to its last, once for each file, and syncs the file and its directory. Retired files that could not be deleted go at a later check in the same way: only for a snapshot that has been read completely.
- **A snapshot is damaged.** It does not count any more, and the log names it. The one before it takes its place if the journal behind that one is still complete. If there is none, the next check writes a new one. A rebuild also takes the next good snapshot, or refuses if there is none. Every record of a snapshot has a checksum. The number in its header, up to which it covers the journal, has none; a snapshot written since v1.5.7 repeats it at the end. In one from an older version a wrong number there is not noticed, until the next snapshot replaces it.
- **Writes come as fast as the journal can be read.** The log says `the journal grows as fast as it can be read`. Nothing is removed, and the next check tries again. If the message comes at every check, the journal goes on growing: slow the writes down for a moment, or give the store a faster disk.
- **A record of the journal cannot be read.** Nothing is removed. The message names the file and the last good record. The store itself goes on, but a rebuild could not get past that record. So the next check writes a new snapshot. It covers the damaged file and frees the journal from it. If the journal is damaged again and again, this happens twice within an hour at most; after that the log only reports it. Until then do not restart the server, because a start refuses a journal with such a file. Look for a failing disk. With journal retention the damaged file stays as history: a start and a rebuild do not need it once a snapshot covers it, but the transaction log procedures report it.
- **The list of the journal files is damaged.** `wal/segments/manifest.json` ends with a checksum. If it does not match, a start, a rebuild and every check refuse with `the checksum of … does not match`, because a wrong number in this file could leave records out without a word. Stop the server, move this one file out of the data directory and start again. The names of the journal files say which records they hold, so the start reads all that are there and writes a new list at the next check. Do not delete or rename any other file in `wal`.
- **The store is damaged and its journal has a hole.** The automatic rebuild refuses before it moves anything, and names the file and the last record it can read. A file has a hole if it has fewer records than the list says. The numbers of the records may have gaps: a full disk can have refused one. A file that v1.5.6 or an older version has listed has no count. There the last number in its name counts, unless the file is still as long as the list says; for a file from before v1.5.0 the original counts that the format upgrade has left beside the journal (`wal.before-v4-v6` or `wal.pre-v4-…`). A record missing in the middle of such a file is not noticed. It never goes on without the records behind the damage. Restore a [backup](backup-restore.md) into a new directory.

The journal is never shortened without a snapshot on the disk that covers what goes, and the snapshot a rebuild would start from is never pruned, whatever its age.

## Compaction boundary

The automatic worker:

1. Finds the recovery point. If it comes from an earlier process, or if the journal before it has not been retired yet, reads it completely and syncs it. Then retires what is left of that journal.
2. Acquires the mutation barrier and checks that accepted native publication permits a snapshot. Goes back to sleep unless one is due.
3. Seals the active journal file. This is the cut: every record before it is in a finished file, every later one in the next file.
4. Flushes acknowledged write-behind generations into Badger, syncs it and pins its state. Writes go on from here.
5. Streams entities to a temporary snapshot, syncs it, renames it, and applies platform directory-sync policy.
6. Calls `ManageSnapshot(ctx, sequence, storage.WALSnapshotTruncate)` to retire covered history: it reads every file that stays from its first to its last record, publishes the manifest without the covered files, and deletes them. A file that stays is not rewritten, with one exception: with asynchronous writes, a file that retention keeps can still have an open list of property names, and closing it writes the file once more. The finished files are read while COMMITs go on. Only what has come in meanwhile is read under the journal's lock: as a rule at most 1 MiB, and never more than 32 MiB. How long that takes depends on the disk.
7. Prunes old snapshot files, also if step 6 has failed.

The snapshot and sequence must describe the same publication cut. Snapshot creation can delay writers behind the barrier and performs I/O proportional to stored data. It is not constant-time. Automatic snapshots use binary streaming format version 3 despite their `.json` suffix. That format includes schema definitions at the same cut as entities. Later schema changes and whole-namespace retirements are replayed from the WAL.

Incomplete snapshots are not recovery points. Persistence errors prevent corresponding truncation. Invalid manifests, unsupported formats, and unreadable records are not permission to discard history.

## Retained segments

Zero/zero segment limits mean compaction drops covered entries; they do not enable an unlimited ledger. Setting either enables retention. Covered segments whose creation time is inside the age window stay, and of the others the newest up to the count. With age protection enabled, total retained segments can exceed the count setting. Every snapshot seals the active segment, so a segment holds at most what was written between two snapshots. Qualify the required history on the actual store rather than treating these settings as a minimum ledger guarantee.

```yaml
database:
  wal_retention_max_segments: 24
  wal_retention_max_age: "168h"
```

Uncovered segments remain necessary regardless of age. Retention is not a disk-byte cap. WAL retention, recovery snapshots, MVCC history, CDC, and backups have separate lifecycles.

Disable periodic compaction only with a separate snapshot and disk-capacity plan:

```bash
export NORNICDB_WAL_AUTO_COMPACTION_ENABLED=false
```

This stops the worker, not ordinary rotation or manually invoked maintenance.

## Embedded maintenance

Use `WALEngine.EnableAutoCompaction(snapshotDir)` / `DisableAutoCompaction` on a WAL-wrapped engine. `GetSnapshotStats()` returns `(totalSnapshots int64, lastSnapshotTime time.Time)`, not a struct with disk savings.

`WAL.ManageSnapshot` provides:

- `storage.WALSnapshotTruncate`: check what stays, then retire the covered files or apply the configured retention. A sequence in the middle of a file keeps that file whole.
- `storage.WALSnapshotRetention`: prune sealed, covered segments without flushing/rotating the active WAL. Sequence zero is a no-op.

Raw `WAL.CreateSnapshot` builds an in-memory snapshot. It neither persists it nor establishes the wrapper's publication/mutation barrier. Do not follow it with truncation on a live database without matching coordination and successful persistence. Prefer the coordinated WAL engine lifecycle.

## Inspect the transaction log

You can query WAL entries directly via Cypher:

```cypher
// The 1,000 most recent entries of the current database
CALL db.txlog.entries() YIELD txId, db, kind, seq, timestamp, payload
RETURN seq, kind, txId, timestamp, payload
ORDER BY seq;

// Entries from sequence 1000 to 1200 (inclusive)
CALL db.txlog.entries(1000, 1200) YIELD seq, kind, txId
RETURN seq, kind, txId
ORDER BY seq;

// Entries of one transaction, at most 200 of them
CALL db.txlog.byTxId('tx-123', 200) YIELD txId, db, kind, seq, timestamp, payload
RETURN seq, kind, txId, timestamp, payload
ORDER BY seq;
```

- `db.txlog.entries(fromSeq = null, toSeq = null)` returns the current database's entries from `fromSeq` (inclusive, at least 1) to `toSeq` (inclusive; `null` or `0` is no upper bound). Without either, it returns the 1,000 most recent entries.
- `db.txlog.byTxId(txId, limit = null)` returns the current database's entries of one transaction; `limit` caps how many (`null`, `0` or less is no limit).
- Both yield `txId` (the entry's transaction ID, `""` when it has none), `db`, `kind` (the operation, such as `create_node` or `tx_commit`), `seq` (the WAL sequence), `timestamp` (RFC 3339, UTC) and `payload` (the entry's JSON data).
- Arguments may be literals, parameters or variables.

### Reading compressed WAL records offline

The WAL is a sequence of individually framed records, not a single compressed
archive. Write-behind commits use the typed MessagePack recovery representation;
payloads of at least 512 bytes are normally compressed with Zstandard at its
default speed level. Smaller payloads, and payloads written when the compressor
is unavailable, are stored uncompressed. Other record types and property
dictionary controls have their own payloads. Each frame carries its own length,
checksums and completion marker, so running `zstd -d` on `wal.log` as a whole
will not produce readable records.

For an offline inspection, first stop the database or take a consistent copy
of its complete WAL directory, including `wal.log` and `segments/`. Keep the
original backup and WAL together. From a NornicDB source checkout matching the
version that wrote the WAL, run:

```bash
go run ./scripts/wal-read -dir /path/to/copied/wal -from 1 -to 100 > wal.jsonl

# For an encrypted WAL, provide a protected file containing the raw 32-byte
# storage encryption key (never pass the key in a command-line argument).
go run ./scripts/wal-read -dir /path/to/copied/wal -key-file /path/to/key > wal.jsonl
```

The reader uses the same frame, decompression and typed-payload decoders as
NornicDB and writes one JSON object per entry. `-from` and `-to` are inclusive;
use `-to 0` to leave the upper bound open. The output is for inspection, not a
restorable backup. Buffered records render physical `writes` as a list of
base64-encoded `key` and `value` bytes and `deletes` as base64-encoded keys;
these are binary Badger keys, not text. To inspect a key as hexadecimal, copy
its base64 value from the output and run:

```bash
python3 -c 'import base64,sys; print(base64.b64decode(sys.argv[1]).hex())' 'BASE64_KEY'
```

An `entity_commit` payload contains a base64-encoded semantic transaction.
Decode that value to bytes and pass it to the Go
`storage.DecodeEntityTransaction` API to inspect its logical operations.
Property-dictionary authority controls are used by the reader and are not
emitted as ordinary entries.

The WAL may contain application data. Store the JSON output with the same
access controls as the database. A read may stop at an incomplete tail or skip
a damaged regenerable embedding entry, so an inspection is not by itself proof
that a backup is complete; check recovery diagnostics and verify the backup.

---

## Operations

Monitor complete WAL/snapshot directories, successful snapshot time, free space, retention, and failed flush/sync/truncation messages. Short intervals add I/O and writer latency; long intervals retain replay work. Measure recovery on a copy instead of assuming fixed timings or percentage savings.

If disk use grows, check snapshot completion, uncovered segments, and intentional retention. Check permissions/free space before retrying. Never delete the active WAL as a memory or disk-space workaround.

If the server reports `wal: accepted write awaiting recovery`, the accepted
write has no confirmed final outcome. Correct the underlying storage error,
including free space. Before the next automatic snapshot or recovery baseline,
the WAL engine repairs a failed buffered writer at the last verified complete
record boundary and retries the configured sync barrier. It then settles
parked commands from the journal: a recorded command resumes its original
native receipt exactly once, and an unrecorded command is discarded without
application. This recovery does not append the command again.

A failed flush, sync or journal read leaves the command pending and refuses
the snapshot cut. Freshly registered and in-flight appends are not candidates
for this recovery. Native restore still refuses replacement while accepted
commands remain pending. Unrelated writes can continue if storage and the
journal are healthy. Check the original write's final outcome before retrying
it, and confirm that the next snapshot completes. If recovery still fails,
preserve the complete directory and investigate the reported storage error;
normal restart recovery remains available.

## Format upgrades and rollback

Preserve a verified pre-upgrade backup with matching WAL/search/replication state. Authorize required migrations with `--upgrade-storage`; retain protected migration copies until validation succeeds. Restore matching pre-upgrade state for rollback. See [Recovery format compatibility](recovery-format-compatibility.md).

## Implementation reference

[Coordinated compaction](../../pkg/storage/wal_engine.go), [configuration/retention](../../pkg/storage/wal.go), [streaming publication](../../pkg/storage/snapshot_stream.go), and [temporary-file handling](../../pkg/storage/snapshot_temp.go).
