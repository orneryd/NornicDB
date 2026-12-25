# Replicated entity commits in v1.4.4

Explicit entity write transactions commit on the current leader. A follower returns
`NotALeader`; retry the complete transaction on the leader so its reads and writes
share the correct snapshot. Ordinary direct writes retain follower forwarding.
The leader prepares the mutation and checks its admission before recording it.

Preparation preserves the originating write policy: direct writes retain native
commit durability, implicit bulk writes retain configured write-behind eligibility
even for a single item, and explicit transactions retain explicit commit durability.
Receivers preserve that policy. WAL recovery physically applies already accepted
writes without issuing another buffered acknowledgement or WAL record.

Accepted work belongs to its commit coordinator. A caller cancellation or timeout
does not prove rollback: the write can still apply. Pending work retains its quota
reservation until application or a definite discard. Check the resulting data before
issuing a new, non-idempotent request after an uncertain outcome.

Direct Go writes expose errors after acceptance as `*storage.AcceptedCommitError`.
Use `errors.As` to inspect `State` (`CommitApplied` or `CommitRecoveryPending`)
and `LogicalID` when available. Identify `*storage.AcceptedCommitError` with
`errors.As`, then inspect its `Err` field for diagnostics. Ordinary `errors.Is`
traversal stops at this accepted-outcome boundary: an underlying conflict or
cancellation must not make a committed or recovery-pending command look like a
fresh rejection that a driver can safely resubmit.
An error from a failed forwarded reply is recovery-pending because the leader
may have accepted the request. A definite pre-admission rejection remains an
ordinary error. Do not roll back catalog admission on an accepted error.

An outer WAL wrapper preserves the first authoritative commit submitter and its
admission gate, even when that decorator inherits ordinary CRUD methods. Observed
updates use the registered namespace preparer before journaling. Preparation and
journal admission share one snapshot barrier; accepted submission owns its release.
Ordinary native blind writes retain their existing staging path.

Bulk deletion still skips absent and repeated IDs. Only actual deletions enter
the accepted semantic record. Replaying a previously accepted transaction after
prefix deletion does not resurrect its entities; a new write requires a new
transaction identity.

## Record-size admission

Cluster journals use the standard 16 MiB frame policy. That limit applies to
encoded records, not property lengths. The replication record contains base64
command bytes, so its size can exceed the native semantic record's size.

Leaders check the replication record's capacity before transferring a prepared
command to an asynchronous worker or Raft queue. A capacity refusal is a definite
rejection: it creates no commit record or graph mutation. It must not be reported
as an accepted command with an unknown outcome. Accepted records still retain the
existing completion and recovery guarantees if I/O, quorum waiting or a caller's
wait fails later.

Admission reserves metadata space for the largest sequence number, checksum and
timestamp. Near the frame limit, a record may need a few more bytes of headroom
than an immediate append at a small sequence. Sequence assignment still belongs
to the append lock. The WAL format and configured record policy are unchanged.
Fitting commands are measured from their existing byte lengths; admission does
not re-encode or copy their payloads.

## Accepted-command journal identity

An accepted entity transaction is identified by its database namespace and
logical transaction ID together. Go callers may reuse a logical ID in another
database, but must use a new ID for a new transaction in the same database.
The replication journal uses that same identity for live publication and retained
journal reconstruction. Retrying a command keeps its original publication position,
including after pruning the streaming cache or reopening the journal. The WAL
wrapper also keys pending receipts by this pair. Concurrent writes in different
databases receive separate receipts and records even if their logical IDs match;
a retry within one database still joins that database's accepted command.

`Command.RequestID` remains the identity for direct, nontransaction commands.
For `CmdCommitTransaction`, the accepted envelope is authoritative: changing a
transport request ID neither creates a new transaction nor suppresses a distinct
accepted transaction. `AcceptedEntityCommitHandle.Identity()` exposes the immutable
namespace and logical ID to local publication without decoding the payload again:

```go
namespace, logicalID := accepted.Identity()
```

The handle retains that identity after the prepared frame is settled. On remote
application, the existing validated envelope supplies the same pair. No command
wire field, WAL format, Badger key or persisted entity payload changes. Upgrading
prevents new projection omissions; it cannot reconstruct commands omitted from a
historical journal. Existing replicas that may have missed such writes need a
verified snapshot resynchronization from the authoritative database.

## Retired low-level replication commands

The internal `CmdCypher`, `CmdSetProperty` and `CmdBatchWrite` entry points are
removed. Their numeric wire slots remain reserved; historical commands in those
slots fail explicitly instead of being interpreted as a different command or
silently replayed. `StorageAdapter.SetExecutor` is removed with raw-query replay.

Use the normal Cypher API over Bolt or HTTP for queries and property changes. For
an atomic group of entity changes, use an explicit transaction through those APIs,
or the Go transaction API and its prepared commit route. Do not submit raw query
text or the retired batch payload directly to a replicator.

Upgrade every cluster member before using the new atomic entity commit envelope.
A node must understand the envelope and accepted semantic WAL record to replay
those writes correctly. Do not downgrade a store containing those records to a
version that cannot read them. Before upgrading an installation with outstanding
retired raw-command records, drain them using the old version and verify its state;
keep a backup. The new version does not automatically translate those records.

This release emits semantic entity-transaction format 3. Its timestamp encoding
keeps an unset time distinct from the Unix epoch, and its embedding metadata
encoding preserves absent versus explicitly empty maps. The reader still accepts
format-2 records with their original interpretation; format 2 cannot distinguish
an epoch timestamp from its historical zero/unset encoding. No stored Badger key
or node/relationship payload migration is introduced by this wire change.

Every reader of new records, including replicas and recovery tools, must support
format 3 before writes resume. This is an operator-coordinated upgrade requirement,
not automatic peer-version negotiation. Do not run mixed format-2-only and
format-3 writers/readers, or downgrade a WAL containing format-3 records to an
older reader. Restore using a compatible binary and retain a pre-upgrade backup.


## Custom Go storage adapters

`NewDatabaseManager(ctx, storage.Engine, config)` and catalog mutations now require
an explicit operation context; see [catalog API migration](catalog-context-api.md).
An engine used for managed writes must expose `storage.ManagedEntityEngine`: native transactions,
coherent stored-entity observation, commit submission, and the shared
`storage.ManagedEntityRuntimeRegistry`. Native engines provide these capabilities.
The registry keeps one accounting, reservation and limit-policy owner for each
physical namespace across manager views.

Count-store decorators also forward `storage.NamespaceEdgeTypeStatsProvider`.
`NamespaceRelationshipCount` dispatches its typed tier to that provider; a
missing capability is `ErrInvalidData`, never a global count or a scan.

A transparent decorator implements `storage.EngineUnwrapper.GetInnerEngine()` to
expose its actual backing engine. A decorator that applies write policy also
implements `storage.EntityWriteBoundary.WithEntityChange`. It must reject the
operation or invoke the supplied staging continuation exactly once, returning its
result. It must not perform a separate write instead of that continuation.

A read-policy decorator uses
`storage.StoredEntityReadBoundary.WithStoredEntityRead` to wrap the supplied
point-read or scan continuation exactly once. This preserves the transaction's
actual snapshot; it must not substitute a later independent read.

If required managed capabilities are absent, the requested entity mutation fails
with a descriptive `storage.ErrInvalidData` before staging. Existing unlimited,
uninitialized opaque-engine paths remain available; they do not supply the atomic
managed-write contract merely by implementing `storage.Engine`.

Go consumers applying a semantic replication payload now call
`storage.DecodeEntityTransaction(payload)` first and pass its envelope and
operations to `storage.SubmitAcceptedEntityTransaction(ctx, engine, envelope,
operations, settle)`. This replaces the former byte-payload parameter and lets
the replication owner reject malformed data before recording it without decoding
the same transaction twice. Accepted transactions that later fail locally remain
available for recovery.

## Compact relationship timestamps

New compact V2 relationship bodies use previously unused flag bits 2 and 3 to
mark unset `CreatedAt` and `UpdatedAt`. The format byte, key layout, field offsets,
header length, property encoding and raw nanosecond fields stay unchanged. An
epoch value remains a real instant; only an explicit unset flag selects the zero
time. Normal nonzero images retain their existing bytes.

Existing writers used only flag bits 0 and 1. Existing valid bodies therefore
keep their original interpretation, and the V1 migration reader is unchanged.
No existing body is rewritten and no in-place migration or storage-version bump
is required. Previously lost unset times cannot be inferred from old wrapped
nanoseconds and are not backfilled.

All readers of newly written unset-time bodies must include this correction.
Older binaries ignore the new flags and misread those new unset values; downgrade
is unsupported without restoring a pre-upgrade backup. This is a reader rollout
constraint, not a claim that old binaries can understand the added semantics.

## Native image interpretation

`BeginEntityTransaction(ctx, engine, mode)` binds the originating durability policy.
Node updates use `tx.UpdateGraphNode(ctx, storage.NodeUpdateRequest{Before: before, After: after, Policy: policy})`.
`Engine.UpdateNode` accepts the same request; relationship updates accept
`storage.EdgeUpdateRequest{Before: before, After: after}`. `ClientNodeEdits` retains normal managed-embedding
reconciliation; `StoredNodeImages` applies a complete authoritative stored image.
The decoded accepted semantic coordinator selects the latter. Each operation
supplies its policy, allowing a client edit and an authoritative image to share
one transaction while preserving their different sidecar semantics. Both use
one staging implementation. The old pointer-only update signatures are retired;
Go integrations must migrate their callers and engine implementations.

`Before` is the immutable image actually read by the writer. Keep it unchanged
until the transaction ends, and construct an independent `After` image (copy only
fields being modified). A peer deletion after that observation is a retryable
conflict, rather than an absent-target error or an upsert. A nil `Before`
deliberately selects a blind image write, used by restoration and replay owners.
Read-only operations retain no observation map. Namespace adapters bind `After`
while preserving the caller's observation; replicated observed writes carry both
images to the leader, which validates and normalizes them before publication.

An update carrying an unchanged UNIQUE key does not acquire that key again.
If another writer wins, the losing non-key update returns `storage.ErrConflict`
(`Neo.TransientError.Transaction.Outdated`), while a genuine newly claimed
key retains `ConstraintValidationFailed`. Commit checks compare retained mutation
preimages against the current merged stored state, bypassing unversioned caches.
Buffered snapshots retain their begin-time target presence across generation
retirement; commit, rollback and engine close release those pins and memory leases.

Infrastructure failures while reading or decoding commit validation state return
`*storage.CommitFailureError`. Its `Cause` remains in the error chain; the shared
HTTP/Bolt mapper reports `Neo.DatabaseError.Transaction.TransactionCommitFailed`
instead of a constraint violation, retryable conflict or syntax error. For example:

```go
err := tx.Commit()
var readFailure *storage.CommitFailureError
if errors.As(err, &readFailure) {
    // Inspect readFailure.Cause or use errors.Is for the original storage error.
    return err
}
```

These checks and snapshot pins change no Badger keys, persisted payloads, WAL
encoding or storage version.

```go
tx, err := storage.BeginEntityTransaction(ctx, engine, storage.CommitModeExplicit)
if err != nil { return err }
defer tx.Rollback()
before, err := tx.GetNode(ctx, id)
if err != nil { return err }
after := *before
after.Properties = map[string]any{"name": "updated"}
if err := tx.UpdateGraphNode(ctx, storage.NodeUpdateRequest{
    Before: before, After: &after, Policy: storage.ClientNodeEdits,
}); err != nil { return err }
return tx.Commit()
```

Transaction pending indexes mirror already-staged writes. Cancellation remains a
preparation outcome; index retirement cannot abort halfway through an accepted
staging step and leave point, label and property reads reporting different state.

The redundant Go batch replay helper `ReplayWALEntries` is removed. Keep the
single-entry `ReplayWALEntry` applier and accumulate its actual outcomes with
`ReplayResult.Record`; see the [WAL migration example](../architecture/wal-property-bindings.md#go-batch-replay).

## Namespace DROP and Restore accounting

A whole-namespace DROP retains a durable cleanup intent until its intrinsic
cleanup is complete. If cleanup fails, error-returning graph reads and writes for that namespace return
`storage.ErrConflict`; global graph scans and counts also fail while they would
include the unfinished namespace. Explicitly scoped reads and writes for other
namespaces remain available. Retry the same DROP to finish cleanup. Opening the
store or restoring a backup with an unfinished intent completes that cleanup before
serving graph operations.

`DatabaseManager.DropDatabase` also records its catalog intent before native
deletion. A rejected intent write leaves the data and live catalog intact.
After admission, an error keeps the database unavailable (`ErrDatabaseOffline`)
until retry or writable manager startup completes removal. Catalog completion is
synced before a successful DROP returns, so same-name recreation cannot inherit
an old pending catalog intent. Read-only managers retain pending state without
applying cleanup. Physical deletion continues through the native prefix owner.

Successful Restore invalidates initialized managed usage in attached managers.
The next managed write reads actual restored usage before admission, preserving
the namespace's configured limits and outstanding reservations. Size reporting
retains its existing last-known-value contract until refreshed; it is not an
admission snapshot.


## Typed Go admission and publication

`PrepareEntityCommit(ctx, EntityCommitRequest{LogicalID: id})` prepares changes
already staged by the caller. Replay passes its existing decoded `Operations`
slice in that request. Admission observes the durable or acknowledged receipt
once before applying the operations; an existing receipt skips them entirely.
The request does not copy the slice or allocate a staging callback.

`PublishCommit(ctx, CommitPublication{AfterPublication: callback})` is the single
native publication implementation. The callback runs once after successful
publication, after locks are released and before synchronous listeners. A
canceled or rejected commit does not invoke it. Accepted preparation uses its
private continuation; public callers cannot publish a detached transaction.

These replace `PrepareLogicalCommitReceipt`, `CommitContextWithPublication` and
the separate private preparation/publication implementation. Migrate Go callers
to the typed requests; no compatibility forwarding entry points remain. Standard
transaction-interface `Commit` and `CommitContext` remain supported. HTTP/Bolt
behavior and persisted Badger keys and payloads are unchanged.


Encoding also uses one typed `EntityTransactionRequest`: pass only `Prepared`
for an accepted commit, or supply `Namespace`, `LogicalID`, `Operations` and
`Mode` for decoded operations. Combining the two sources is rejected. Replication
and WAL callers use the immutable prepared source directly, avoiding the public
`Operations()` diagnostic copy. That diagnostic view now detaches before-images
and cascading-deletion IDs as well as after-images; changing a returned image
cannot mutate the accepted commit. The semantic transaction wire is unchanged.

See the [transaction contract](../user-guides/transactions.md) for conflict and uniqueness behavior.

### Context-bearing authority and drains

`PreparedEntityCommit.RetainAcceptedAuthority(ctx)` is the single authority
retention entry point. Replace calls to `RetainAcceptedAuthorityWithContext`
with this name; former no-argument calls supply an explicit context, or `nil`
when the existing durable owner's hold must not be canceled. Accepted native
completion keeps its independent lifetime.

`BadgerEngine.FlushWriteBehind(ctx)` replaces both former flush signatures.
Callers waiting for admission pass their request context; recovery and snapshot
owners that must finish after acceptance pass `nil`. Cancellation stops the
waiter without discarding independently accepted replay. Implementations of
optional flush capabilities must accept `context.Context` as well.


### Individual buffered mutations and index visibility markers

Use `WriteBehindBuffer.Append(BufferedMutation{Kind: BufferedOpNode, Node: node})`
(and `BufferedOpEdge` or `BufferedOpDelete`) instead of the retired per-kind
append methods. Check its error: invalid kind/payload combinations are rejected
without changing the read epoch or the overlay. Node/edge payloads are copied
before admission; their ID comes from the payload. Replay records remain private.
Nil node/edge payloads still count as one operation, and an empty delete ID still
names the wildcard scope.

Use `BadgerEngine.SetIndexTombstones(keys, true)` to hide index entries and
`SetIndexTombstones(keys, false)` to remove those visibility markers. This replaces
`WriteIndexTombstones` and `DeleteIndexTombstones`; empty batches remain no-ops.
These Go API changes do not change Badger keys, payloads, WAL, or storage version.

### Exact managed-vector references in the local journal

A property update can retain managed chunk vectors through an exact local WAL
reference. Before emitting that reference, the journal records a complete anchor
of an already committed predecessor. Replay validates the anchor's node body,
then restores its managed vectors through the existing sidecar owner. Missing or
mismatched predecessors fail recovery; vectors are never regenerated or replaced
with another image to make a reference succeed.

The first anchor includes the complete managed vector payload. An acknowledged
embedding writes its anchor before returning success. Later updates can reuse
it through a bounded proof cache; cache eviction and an audit of the same node
can require another anchor. A completed snapshot can prove unchanged nodes
even when another node is audited. Journal retirement clears old anchor proofs
and retains proofs from anchors newer than the snapshot cut; a verified
snapshot supplies the remaining unchanged images. Version 2 anchors carry a
fixed-size proof for restart reuse; version 1 anchors still replay. Report the
first-anchor and steady-state costs separately. Named vectors and embedding
metadata remain complete in each semantic update. Changed managed vectors also
remain complete.

Anchors may span existing WAL frames under either record policy. This exception
does not lift ordinary transaction or replication capacity limits. WAL-local
reference records use semantic version 7; ordinary portable records keep version
3. Peer replication continues to send complete images because a local anchor does
not prove peer availability. Badger keys, node payload layout and storage version
are unchanged.

Go embedding callers now pass the encoding request explicitly:

```go
accepted, payload, err := storage.AcceptEntityCommit(ctx, engine,
    storage.EntityTransactionRequest{Prepared: prepared})
```

`ManagedVectorReferences` is opaque. Its zero value requests complete images.
Consumers that decode and stage an existing envelope must pass its
`VectorReferences` into `EntityCommitRequest`; canonical
`SubmitAcceptedEntityTransaction` does this automatically. A receipt is checked
before resolving references, so duplicate replay can succeed after its original
predecessor image has been replaced.
