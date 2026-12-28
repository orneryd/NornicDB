// Package storage - BadgerDB transaction wrapper with ACID guarantees.
//
// This file implements atomic transactions for BadgerDB with full constraint
// validation and rollback support.
package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/util"
)

type snapshotLabelCacheKey struct {
	scope         string
	queryNodes    bool
	projectionKey string
}

// BadgerTransaction wraps Badger's native transaction with constraint validation.
//
// Provides ACID guarantees:
//   - Atomicity: All operations commit together or none do
//   - Consistency: Constraints are validated before commit
//   - Isolation: Changes invisible until commit
//   - Durability: Badger's WAL ensures persistence
type BadgerTransaction struct {
	// The transaction lock covers each Get through the last use of its item.
	bodyReader *badger.PointReader
	// Author: NOR-288 lane (Codex), 2026-10-26. Accepted log application is
	// already validated input, not a new transaction admission decision.
	acceptedApplication bool
	// capture is the commit's change-capture decision (changeCaptureLocked):
	// made once, then used by its store-limit check, its application and every
	// retry of that application (NOR-412).
	capture changeCaptureDecision
	// endpointsDecided records a prepared commit's one buffered-aware endpoint
	// check, taken before its durable decision; publication does not repeat it.
	endpointsDecided               bool
	clientDetached                 atomic.Bool
	commitLogicalID                string
	commitReleaseAcceptedAuthority func()
	mu                             trackedRWMutex

	// writeAdmission decides whether the transaction may write, before its
	// first write (SetWriteAdmission); nil once it admitted, or without one.
	writeAdmission func() error
	// Fine-grained schema observations survive staging so a later commit
	// context cannot lose the authorization view used by the write.
	constraintAdmissions []*constraintAdmission

	// entityLocks are the write locks of the existing nodes and
	// relationships the transaction's statements write, held until it ends
	// (LockNodeForWrite, NOR-213).
	entityLocks entityWriteLocks

	// mutationSources are the entity observations whose values flowed into
	// mutation value expressions; the commit conflict/publication owner
	// validates them (transaction_mutation_sources.go).
	mutationSources mutationSourceDependencies
	// mixedReadCut is set when MERGE uses a newer locked holder
	// without moving its observed snapshot. Normal reads never need the
	// write-population check; the atomic flag keeps their fast path lock-free.
	mixedReadCut atomic.Bool

	// changeCapture holds the database's change log while a capturing
	// commit runs (change_capture.go, #937).
	changeCapture *txChangeCapture

	// Transaction identity
	ID        string
	StartTime time.Time
	Status    TransactionStatus
	readTS    MVCCVersion
	// beginSnapshot freezes per-namespace MVCC sequences as of
	// BeginTransaction time. When the transaction lazily pins to a
	// namespace later (via the first prefixed write or SetNamespace),
	// readTS is rebound to beginSnapshot[namespace] rather than the
	// namespace's CURRENT sequence — peer commits that landed between
	// our begin and our pin must remain invisible for snapshot
	// isolation to hold. Namespaces not present in the snapshot (i.e.
	// created after our begin) bind to sequence 0, which correctly
	// treats anything committed under them as post-begin.
	beginSnapshot map[string]MVCCVersion
	// inflightAtBegin is the cut's copy of the reservation ledger: the
	// versions unpublished at the snapshot (mvccReservations); nil when
	// there were none. closeLocked releases it.
	inflightAtBegin *mvccCut
	// Cache the retained changed identities for this pinned read cut and family.
	indexDeltaValid          bool
	indexDeltaKind           uint8
	indexDeltaAll            uint64
	indexDeltaNodeGeneration uint64
	indexDeltaEdgeGeneration uint64
	indexDeltaReadTs         uint64
	indexDeltaNodes          []NodeID
	indexDeltaEdges          []EdgeID
	// The current label probe of nodeCandidatesSinceSnapshot observes mutable
	// committed data and is keyed to the node generation it sampled.
	indexRepairCurrentLabel    string
	indexRepairCurrentLabelGen uint64
	indexRepairCurrentLabelMin int64
	// indexHold keeps the index entries of the transaction's snapshot
	// (nodeIndexHistory) until it commits or closes, and indexFills is the
	// number of index fills before that snapshot (nodeIndexFills).
	indexHold  *nodeIndexHold
	indexFills uint64
	// indexesPublished is set once every commit in the snapshot has published
	// its index entries. Until then unpublished are those that had not.
	indexesPublished bool
	unpublished      *unpublishedCommits
	// lifecycleSeq is the engine's prefix-delete sequence at begin
	// (prefixDroppedSince): a delete of this transaction's namespace, or a
	// maintenance pass over it, that started since fails its commit.
	lifecycleSeq uint64
	// bufferEpoch is the write-behind buffer's read epoch at begin
	// (replayedSinceBeginLocked).
	bufferEpoch uint64
	// CommitVersion is assigned once for a successful commit that mutates storage.
	CommitVersion MVCCVersion

	// bufferedAck is set when Commit acknowledged through the write-behind
	// buffer instead of a durable Badger commit (commitBufferedLocked). The
	// executor uses it to suppress durable receipt metadata on the ACK path.
	bufferedAck atomic.Bool

	// namespace pins this transaction to a single database namespace. It is
	// set lazily on the first prefixed write (or eagerly via SetNamespace by
	// callers that already know the target). Every subsequent mutation must
	// share this namespace; mixed writes return ErrCrossNamespaceTransaction.
	// Per-database MVCC counters and per-namespace lifecycle registries depend
	// on this invariant — without it, two namespaces' versions could collide.
	namespace                 string
	knowledgeSchema           *SchemaManager
	knowledgeSchemaDefinition *SchemaDefinition
	knowledgeSchemaDirty      bool
	schemaRuntime             *SchemaManager
	schemaTransaction         bool
	// schemaAdmission owns the live manager's compound DDL admission from
	// before this transaction's snapshot until native publication or rollback.
	schemaAdmission *SchemaManager
	onlineNodeIndex *onlineNodeIndexBuild

	// walMutationAdmission is the journal mutation admission an autocommit
	// schema statement's begin took before this transaction's exclusive
	// lifecycle lease (WALEngine.BeginTransaction). Its commit reuses it, and
	// closeLocked releases it when the transaction never commits.
	walMutationAdmission *nativeWALAdmission
	// walCommitOwner is the WAL decorator that owns the journal mutation
	// admission of this transaction's ordinary prepared commit. Preparation
	// takes that admission before the store's write barrier, and closeLocked
	// releases it when the prepared command never submits.
	walCommitOwner *WALEngine

	// Badger's native transaction. It carries the transaction's conflict-
	// tracked reads; statement-time writes are staged in pendingWrites /
	// pendingDeletes instead (see stagedKV), so it stays far below Badger's
	// per-batch limit until commit. During a large commit it is the batch
	// currently being filled (see Commit).
	badgerTx *badger.Txn

	// Independent read-only snapshot keeps planning reads out of writer SSI
	// while excluding MVCC versions reserved but not yet physically committed.
	snapshotTx    *badger.Txn
	beginPresence *transactionBeginPresence

	// badgerDB is the engine's Badger handle the transaction began on; the
	// engine clears its own reference on Close.
	badgerDB *managedBadgerDB

	// badgerReadTs is the published Badger timestamp both badgerTx and
	// snapshotTx read at; it is registered with the engine's commit oracle
	// while badgerReadHeld, so compaction keeps every version they can see.
	badgerReadTs   uint64
	badgerReadHeld bool

	// commitW is the commit writer while Commit writes (see commitWriter).
	commitW *commitWriter
	// commitLease is the write-barrier lease Commit holds until it returns,
	// with the mode it was acquired in. An autocommit schema begin acquires it
	// exclusively before its snapshot and Commit keeps it through publication;
	// a read-only MERGE's shared lease escalates to the schema-exclusive lease
	// at a schema commit; an ordinary commit takes it in Commit.
	// commitCountsHeld and commitEdgeTypeCounts record the count locks it holds
	// while publishing (acquireCommitPublicationLocked).
	commitLease          *writeBarrierLease
	commitCountsHeld     bool
	commitEdgeTypeCounts bool
	// What else the commit in progress has acquired for the transaction, each
	// recorded where it is acquired and cleared where the commit settles it. The
	// end of the transaction gives back the rest (giveBackCommitLocked), so no
	// caller keeps a deferred cleanup that reads the transaction. versionWriter
	// is the native transaction the MVCC version is reserved under,
	// countersWriter the one whose dictionary entries are being committed, and
	// handover the commit being put together for the write-behind buffer.
	versionWriter  *badger.Txn
	countersWriter *badger.Txn
	handover       *bufferedCommit
	// buffered is set the moment the write-behind buffer has taken the commit.
	// counterMax are the numeric-ID high-water marks a written commit still owes
	// the store (nodes, relationships).
	buffered   bool
	counterMax [2]uint64

	// Parent engine for constraint validation
	engine *BadgerEngine

	// Track operations for constraint validation
	pendingNodes map[NodeID]*Node
	// nodeHeadCache memoizes commit-time endpoint head lookups within one
	// validation pass: bulk edge commits repeat endpoints per edge and the
	// engine read is a Badger point read each time. Nil until the first
	// cached lookup; discarded with the transaction.
	nodeHeadCache    map[NodeID]MVCCHead
	pendingIndex     *pendingNodeIndex
	pendingEdges     map[EdgeID]*Edge
	pendingAdjacency map[NodeID]map[EdgeID]*Edge
	pendingBetween   map[pendingBetweenKey]map[EdgeID]*Edge
	snapshotEquality map[snapshotLabelCacheKey]*snapshotEqualityPopulation
	// edgeCreateNoOps records CREATE candidates over stored hidden
	// relationships. They stage only a hidden candidate image:
	// same-transaction SET/UPDATE writes replace that image without buffering
	// body, index, count, callback or WAL work, and without entering pendingEdges
	// or any visible read overlay. The commit owner compares the final image
	// with the latest stored predecessor before acknowledging the no-op or
	// rejecting a permanent different-image conflict.
	edgeCreateNoOps     map[EdgeID]*Edge
	deferredEdgeWrites  map[EdgeID]struct{}
	cancelledEdgeWrites map[EdgeID]struct{}
	deletedNodes        map[NodeID]struct{}
	deletedEdges        map[EdgeID]struct{}
	// droppedEmbeddings holds, per node, the managed embeddings an update in
	// this transaction invalidated (reconcileManagedEmbeddingsLocked), so a
	// later update in the same transaction that carries them back from a copy
	// read before the invalidation doesn't store them again. Nil until the
	// first invalidation.
	droppedEmbeddings map[NodeID]*Node
	// chunkDecodes is the chunk-decode memo (embeddingChunkDecodes) of the
	// update-target reads that read the pinned snapshot and of the commit's
	// stored-entity captures: a chunk value one of them decoded and the memo
	// still keeps is not decoded again for byte-identical stored bytes.
	// Released at close.
	chunkDecodes embeddingChunkDecodes
	// readingWriteTarget is set while an update or a delete reads its target's
	// committed predecessor. Of the transaction's own reads, only that read
	// uses chunkDecodes, and only when it reads the pinned snapshot
	// (readPinnedSnapshotNodeLocked) with vectors.
	readingWriteTarget bool
	// embeddingAbsence is this transaction's one retained "the pinned snapshot
	// holds no embedding record" proof, with the count of the node reads that
	// may take it (snapshotEmbeddingAbsence.recordsAbsent). It is keyed by that
	// snapshot's read version, so a re-pinned snapshot proves again; nothing is
	// retained per node and nothing outlives the transaction. Every read of
	// this transaction's own embedding state asks it, so the point route and
	// the cache-admission probes that ask whether a node has a worker sidecar
	// share the one proof. Caller holds tx.mu.
	embeddingAbsence snapshotEmbeddingAbsence
	// connectedDeletes are nodes a non-DETACH DELETE deleted while
	// relationships still connected them (DeleteGraphNode with RejectConnected), with their
	// state before: deleted for scans and lookups by label, still the
	// endpoints of those relationships, and deleted for good at commit when
	// none is left (resolveConnectedDeletesLocked). Nil until the first one.
	connectedDeletes map[NodeID]*Node
	// snapshotLabelNodes retains completed, immutable label streams for the
	// lifetime of this pinned snapshot, up to the bound of
	// snapshotLabelPopulation. Bounded/aborted streams are never cached, so
	// LIMIT preserves early termination and memory proportionality.
	snapshotLabelNodes map[snapshotLabelCacheKey][]*Node
	// snapshotLabelPopulationBytes is what those streams and the projected
	// ones hold together.
	snapshotLabelPopulationBytes int64
	// snapshotLabelNodeByID indexes the whole nodes of those completed label
	// streams by ID, so a write to a node the statement just read from the
	// snapshot (MATCH (n:L) SET ...) doesn't read the node again
	// (getCommittedNodeLocked). It holds pointers to nodes the streams already
	// keep, not copies.
	snapshotLabelNodeByID  map[NodeID]*Node
	snapshotNodeLabels     map[NodeID][]string
	snapshotNodeLabelBytes int
	// snapshotProjectedLabelNodes applies the same rule to exact property
	// projections. Keeping it separate preserves full-node cache reuse while
	// avoiding a full physical snapshot walk for every repeated projected read.
	snapshotProjectedLabelNodes map[snapshotLabelCacheKey][]*Node
	// snapshotLabelPrefixNodes retains small, early-stopped physical prefixes.
	// These are never treated as complete streams; a later caller resumes the
	// pinned label index after the last cached node when it needs more rows.
	snapshotLabelPrefixNodes     map[snapshotLabelCacheKey][]*Node
	snapshotLabelPrefixNodeBytes map[snapshotLabelCacheKey]int
	snapshotLabelPrefixBytes     int
	snapshotPrefixNodeByID       map[NodeID]*Node
	snapshotPrefixNodeBytesByID  map[NodeID]int
	snapshotPrefixNodeOrder      []NodeID
	snapshotPrefixNodeBytes      int
	snapshotEdgeByID             map[EdgeID]*Edge
	snapshotEdgeBytesByID        map[EdgeID]int
	snapshotEdgeOrder            []EdgeID
	snapshotEdgeBytes            int
	// Snapshot adjacency caches retain only a bounded set of visible edge IDs.
	// Edge bodies are resolved again against snapshotTx on each read so decay
	// filtering and the transaction's pending-edge overlay remain current.
	snapshotOutgoingAdjacency snapshotAdjacencyCache
	snapshotIncomingAdjacency snapshotAdjacencyCache
	operations                []Operation
	// endedOperations is how many operations the transaction had when it ended.
	endedOperations int
	// Lazy index of live create operations in operations[:createsIndexedThrough].
	pendingCreatePositions map[NodeID]int
	createsIndexedThrough  int

	// Buffered writes - collected during transaction, flushed at commit
	// This batches all writes together for better performance while maintaining ACID guarantees
	pendingWrites    map[string][]byte // key -> value for Set operations
	pendingDeletes   map[string]bool   // key -> true for Delete operations
	reusedNumericIDs map[entityWriteLockIdentity]uint64
	// pendingLabelCountDeltas keeps derived count metadata out of Badger's
	// optimistic user transaction. Independent node writes commonly share a
	// label, but they must not conflict merely because their derived counters
	// target the same metadata key.
	pendingLabelCountDeltas map[namespaceLabel]int64
	// pendingNodeCountDelta is the transaction-visible change in total nodes.
	// It keeps total-count coverage checks constant-time after node writes.
	pendingNodeCountDelta int64
	// pendingEdgeTypeCountDeltas is the edge-type analogue: per-type derived
	// count metadata (issue #638) kept out of the user transaction's conflict
	// set and applied right after commit.
	pendingEdgeTypeCountDeltas map[namespaceEdgeType]int64
	// pendingEdgeTypeLabelCountDeltas is the positional (label, type) tier of
	// the same counters, backing the one-labeled-endpoint count shapes. The
	// commit fills it, once (derivePositionalCountDeltasLocked); statements
	// never do.
	pendingEdgeTypeLabelCountDeltas positionalDeltas
	// When true, skip per-operation constraint checks and validate at commit only.
	deferConstraintValidation bool
	// Legacy name: a create reads storage for every ID the caller did not
	// mint (CreateMintedNode). When true, UUID-shaped fresh creates may still
	// skip the commit-time MVCC head reload once the ID is known absent.
	skipCreateExistenceCheck bool
	offlineImport            *offlineImportState
	// implicit marks transactions that were auto-opened by the executor for a
	// single Cypher statement outside an explicit BEGIN/COMMIT. The Bolt
	// session coalesces durability at the end of the session via the
	// deferFlush path (pkg/bolt/server.go), so the per-Commit engine.Sync()
	// in Commit() is redundant — dropping it collapses ~N fsyncs/Msyncs to
	// the session-end flush without weakening the durability contract users
	// actually rely on (explicit tx commit and session close).
	commitMode EntityCommitMode
	// Prepared images are immutable while the detached native continuation
	// retains entity authority. Reuse them for buffered publication accounting.
	preparedEntityCommit *PreparedEntityCommit

	// Transaction metadata (for logging/debugging)
	Metadata           map[string]interface{}
	snapshotReaderInfo SnapshotReaderInfo

	// observed is set once the transaction reads through its snapshot; from
	// then on the snapshot can't move forward (PrepareMergeKey, #961).
	observed bool
	// mergeKeyReleases release the constraint key locks PrepareMergeKey
	// took, one per key; closeLocked calls them.
	mergeKeyReleases   map[uniqueConstraintLockKey]func()
	snapshotDeregister func()
	closedErr          error
}

// currentMVCCReadVersion returns the read snapshot for a transaction in
// the given namespace. Clamps the wall-clock sample to the namespace's
// high-water mark so a backward NTP step cannot make a new transaction
// observe an earlier timestamp than something already committed, then
// reads the namespace's current commit sequence. If namespace is empty
// (transaction has no pinned namespace yet — i.e. no write has named one
// and no SetNamespace was called) the engine returns a wall-clock-only
// version with sequence 0; the transaction must rebind readTS the moment
// its namespace is pinned via refreshReadVersionForNamespaceLocked.
func (b *BadgerEngine) currentMVCCReadVersion(namespace string) MVCCVersion {
	now := time.Now().UTC()
	if namespace == "" {
		return MVCCVersion{CommitTimestamp: now}
	}
	state, err := b.namespaceMVCC(namespace)
	if err != nil {
		return MVCCVersion{CommitTimestamp: now}
	}
	highWater := state.highWaterNanos.Load()
	if highWater > now.UnixNano() {
		now = time.Unix(0, highWater).UTC()
	}
	return MVCCVersion{
		CommitTimestamp: now,
		CommitSequence:  state.seq.Load(),
	}
}

// BeginTransaction starts a new Badger transaction with ACID guarantees for
// the admission its request selects.
//
// At begin time the namespace is unknown. The unpinned scan boundary includes
// the captured namespaces' logical high-water marks as well as wall time, so
// coarse or backward clocks cannot hide rows in the physical snapshot. The
// first prefixed write, point read, or SetNamespace rebinds this boundary to
// that namespace's exact begin-time version.
//
// OrdinaryBegin states that the snapshot needs no lifecycle admission: an
// explicit BEGIN keeps its own snapshot and its commit-time conflict guards.
// AutocommitSchemaBegin states that an autocommit schema statement publishes a
// schema definition built from this snapshot. The engine admits that statement
// exclusively before capturing the snapshot (admitTransactionBegin), and the
// returned transaction owns that lease until its single release at publication
// or rollback.
func (b *BadgerEngine) BeginTransaction(ctx context.Context, request BeginRequest) (*BadgerTransaction, error) {
	// Admission is request-owned: a canceled or expired request must not start
	// a transaction. Once begun, the handle keeps its own captured snapshot
	// lifetime and never retains this request context; each later statement
	// supplies its own context.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lease, err := b.admitTransactionBegin(ctx, request)
	if err != nil {
		return nil, err
	}
	// Every failure below returns the begin's admission to the engine; the
	// successful begin transfers it to the transaction instead, so it is
	// released exactly once.
	defer func() {
		if lease != nil {
			lease.release()
		}
	}()
	b.mu.RLock()
	if b.ensureOpenLocked(false) != nil {
		b.mu.RUnlock()
		return nil, localizedError(localization.StorageTransactionEngineClosed(), ErrStorageClosed)
	}
	badgerDB := b.db
	b.mu.RUnlock()

	lifecycleSeq := b.prefixDrops.seq.Load()
	var bufferEpoch uint64
	if b.writeBehind != nil {
		bufferEpoch = b.writeBehind.readEpoch.Load()
	}
	indexFills := nodeIndexFills.Load()
	indexHold := b.holdNodeIndexEntries(badgerDB)
	defer func() { indexHold.release() }() // unless the transaction takes it
	// The cut: the physical snapshot and buffer prefix, then the logical
	// boundary, so nothing in the snapshot is newer than the boundary. The
	// reservation ledger is told before the snapshot; after it, in one step,
	// the cut takes its wall clock, reads the boundary and copies the ledger,
	// so the copy holds every version unpublished at the snapshot and every
	// later version compares newer (mvccReservations).
	cut := b.mvccReservations.cutStarted()
	snapshotTx, badgerReadTs, beginPresence, err := b.beginTransactionSnapshot(ctx, badgerDB)
	if err != nil {
		b.mvccReservations.cutAbandoned(cut)
		return nil, err
	}
	startTime, beginSnapshot, inflightAtBegin, err := b.mvccReservations.cutTaken(cut, func(now time.Time) (map[string]MVCCVersion, error) {
		return b.snapshotNamespaceVersionsAt(ctx, now)
	})
	if err != nil {
		snapshotTx.Discard()
		beginPresence.release()
		badgerDB.endRead(badgerReadTs)
		return nil, err
	}
	// Unpinned, the boundary starts at the cut's wall clock; pinning replaces
	// it with the namespace's exact begin-time version
	// (refreshReadVersionForNamespaceLocked).
	readTS := MVCCVersion{CommitTimestamp: startTime}
	// Unpinned scans span namespaces in the already captured physical snapshot.
	// A wall-clock-only version (sequence zero) sorts before a committed head
	// at the same timestamp on coarse clocks, or after a backward clock step.
	// Include every captured namespace's boundary until pinning replaces this
	// scan boundary with that namespace's exact begin-time version.
	for _, version := range beginSnapshot {
		if readTS.Compare(version) < 0 {
			readTS = version
		}
	}
	txID := generateTxID()
	badgerTx := badgerDB.newTxnAt(badgerReadTs, true)

	tx := &BadgerTransaction{
		ID:                      txID,
		StartTime:               startTime,
		Status:                  TxStatusActive,
		readTS:                  readTS,
		beginSnapshot:           beginSnapshot,
		inflightAtBegin:         inflightAtBegin,
		indexFills:              indexFills,
		lifecycleSeq:            lifecycleSeq,
		bufferEpoch:             bufferEpoch,
		badgerTx:                badgerTx,
		snapshotTx:              snapshotTx,
		beginPresence:           beginPresence,
		badgerDB:                badgerDB,
		badgerReadTs:            badgerReadTs,
		badgerReadHeld:          true,
		engine:                  b,
		pendingNodes:            make(map[NodeID]*Node),
		pendingEdges:            make(map[EdgeID]*Edge),
		deletedNodes:            make(map[NodeID]struct{}),
		deletedEdges:            make(map[EdgeID]struct{}),
		operations:              make([]Operation, 0),
		pendingWrites:           make(map[string][]byte),
		pendingDeletes:          make(map[string]bool),
		pendingLabelCountDeltas: make(map[namespaceLabel]int64),
		// Derived edge-type counts stay out of Badger's optimistic
		// conflict set, same as label counts (issue #638).
		pendingEdgeTypeCountDeltas:      make(map[namespaceEdgeType]int64),
		pendingEdgeTypeLabelCountDeltas: make(map[edgeTypeLabelDelta]int64),
		Metadata:                        make(map[string]interface{}),
		snapshotReaderInfo:              SnapshotReaderInfo{ReaderID: txID, SnapshotVersion: readTS, StartTime: startTime},
	}
	if lease != nil {
		tx.commitLease = lease
		lease = nil
	}
	indexHold.moveTo(badgerReadTs)
	tx.indexHold, indexHold = indexHold, nil
	return tx, nil
}

// refreshReadVersionForNamespaceLocked rebinds tx.readTS once the
// transaction's namespace is known, registering the snapshot reader at
// the namespace-specific version. Called from pinNamespaceFromIDLocked /
// SetNamespace immediately after tx.namespace is set.
//
// Bind to the begin-time snapshot of this namespace's MVCC sequence
// rather than the namespace's CURRENT sequence. Without this, peer
// commits that landed between BeginTransaction and the lazy pin would
// become visible to this transaction — the snapshotIsolationConflict
// check (head.CommitSequence > tx.readTS.CommitSequence) would compare
// our pinned-in-the-future readTS against an equal-or-older head and
// silently miss real conflicts, breaking SI for concurrent CREATE on
// the same ID, RMW retries on contended counters, and the anchored-
// snapshot read invariants in transaction_snapshot_anomalies_test.go.
//
// A namespace not present in the snapshot was created after our begin;
// pin to sequence 0 and a wall-clock-only timestamp so anything
// committed under it shows up as post-begin (correct SI for a
// namespace that did not exist when we started).
func (tx *BadgerTransaction) refreshReadVersionForNamespaceLocked() error {
	readTS, ok := tx.beginSnapshot[tx.namespace]
	if !ok {
		readTS = MVCCVersion{CommitTimestamp: tx.StartTime.UTC()}
	}
	tx.readTS = readTS
	tx.snapshotReaderInfo.SnapshotVersion = readTS
	tx.snapshotReaderInfo.Namespace = tx.namespace
	if readTS.IsZero() {
		return nil
	}
	deregister, err := tx.engine.acquireSnapshotReader(tx.snapshotReaderInfo)
	if err != nil {
		return err
	}
	if tx.snapshotDeregister != nil {
		tx.snapshotDeregister()
	}
	tx.snapshotDeregister = deregister
	return nil
}

// IsActive returns true if the transaction is still active.
func (tx *BadgerTransaction) IsActive() bool {
	if tx.clientOwnershipError(transactionRead) != nil {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.clientOwnershipError(transactionRead) == nil && tx.Status == TxStatusActive
}

// closeLocked ends the transaction. It is the one end of every path: COMMIT by
// either route, a refused or aborted commit, ROLLBACK, an expired snapshot, and
// a commit left by a panic.
//
// It first gives back everything that needs the transaction's parts, in this
// order: what its commit acquired, its dictionary entries, its native
// transaction and snapshots, its locks and admissions. Only then does it let go
// of the parts themselves, so whoever keeps the ended transaction keeps none of
// them. Locks a commit holds for the length of its own call (entity and value
// authority, write order, notifications) are that call's, held as values. The
// error is that of a large commit whose written portions could not be rolled
// back; it is reported here, and a failed commit returns it too.
//
// A commit that has been published cannot be given back. Whoever ends its
// transaction then, a panic included, completes it: it is committed.
func (tx *BadgerTransaction) closeLocked(status TransactionStatus, discard bool, closedErr error) error {
	if tx.publishedLocked() {
		status, closedErr = TxStatusCommitted, nil
		tx.completeLeftCommitLocked()
	}
	abortErr := tx.giveBackCommitLocked()
	if abortErr != nil {
		tx.engine.log.Error("rolling back a failed large commit failed; storage refuses writes until restart",
			"subsystem", "transaction",
			"transaction_id", tx.ID,
			slog.Any("rollback_error", abortErr),
		)
	}
	tx.mutationSources = mutationSourceDependencies{}
	tx.bodyReader = nil
	tx.preparedEntityCommit = nil
	tx.clearIndexRepairLabelProbesLocked()
	tx.indexHold.release()
	tx.unpublished = nil
	tx.beginPresence.release()
	tx.beginPresence = nil
	tx.inflightAtBegin.release()
	tx.inflightAtBegin = nil
	if tx.badgerTx != nil && tx.engine != nil && tx.engine.idDict != nil {
		// Drop any staged counter state. Safe whether the txn
		// committed (flushTxnCounters already cleared it) or is being
		// rolled back (we don't persist counters for aborted work).
		tx.engine.idDict.discardTxnCounters(tx.badgerTx)
	}
	if tx.badgerTx != nil && tx.engine != nil && tx.engine.propKeyDict != nil {
		tx.engine.propKeyDict.discardTxnCounters(tx.badgerTx)
	}
	if discard && tx.badgerTx != nil {
		tx.badgerTx.Discard()
	}
	if tx.snapshotTx != nil {
		tx.snapshotTx.Discard()
		tx.snapshotTx = nil
	}
	if tx.badgerReadHeld {
		tx.badgerDB.endRead(tx.badgerReadTs)
		tx.badgerReadHeld = false
		if tx.engine != nil {
			tx.engine.pruneIndexScopeFromOracle(tx.badgerDB)
		}
	}
	// After a commit's publication to the constraint cache, so a MERGE
	// waiting for a key finds the committed node.
	tx.releaseMergeAdmissionLocked()
	tx.releaseEntityWriteLocksLocked()
	tx.releaseWriteBarrierLocked()
	tx.releaseSnapshotReaderLocked()
	if schema := tx.schemaAdmission; schema != nil {
		tx.schemaAdmission = nil
		if tx.onlineNodeIndex == nil || tx.onlineNodeIndex.tokenAdmission {
			schema.tokenAdmission.Unlock()
		}
		schema.schemaMutationMu.Unlock()
	}
	if admission := tx.walMutationAdmission; admission != nil {
		tx.walMutationAdmission = nil
		admission.releaseHeld()
	}

	// Neither its commit nor its discard empties Badger's own transaction, which
	// keeps every encoded body it was given.
	tx.badgerTx = nil
	tx.clearSnapshotCachesLocked()
	tx.chunkDecodes.release()
	tx.releaseStagedImagesLocked()
	tx.pendingLabelCountDeltas = nil
	tx.pendingNodeCountDelta = 0
	tx.pendingEdgeTypeCountDeltas = nil
	tx.pendingEdgeTypeLabelCountDeltas = nil
	tx.Status = status
	tx.closedErr = closedErr
	return abortErr
}

// publishedLocked reports that the transaction's commit can no longer be taken
// back: its writer published it, or the write-behind buffer took it.
func (tx *BadgerTransaction) publishedLocked() bool {
	return tx.buffered || tx.commitW != nil && tx.commitW.published
}

// giveBackCommitLocked returns what a commit in progress acquired for the
// transaction and has not settled itself. A completed commit has settled all of
// it but its version, whose retirement is the same either way.
func (tx *BadgerTransaction) giveBackCommitLocked() error {
	var abortErr error
	published := tx.publishedLocked()
	if writer := tx.commitW; writer != nil {
		tx.commitW = nil
		abortErr = writer.abort()
	}
	tx.releaseEdgeTypeCountLockLocked()
	tx.endChangeCaptureLocked(published)
	tx.retireCommitVersionLocked()
	if writer := tx.countersWriter; writer != nil {
		tx.countersWriter = nil
		tx.engine.idDict.discardTxnCounters(writer)
	}
	if commit := tx.handover; commit != nil {
		tx.handover = nil
		commit.abandon(tx.engine)
	}
	return abortErr
}

// reserveCommitVersionLocked allocates the commit's MVCC version under the
// transaction's present native transaction.
func (tx *BadgerTransaction) reserveCommitVersionLocked(ctx context.Context) (MVCCVersion, error) {
	tx.versionWriter = tx.badgerTx
	return tx.engine.allocateMVCCVersion(ctx, tx.badgerTx, tx.namespace, time.Now())
}

// retireCommitVersionLocked retires the reserved version: its commit is
// published, or it failed.
func (tx *BadgerTransaction) retireCommitVersionLocked() {
	if writer := tx.versionWriter; writer != nil {
		tx.versionWriter = nil
		tx.engine.mvccReservations.publishTxn(writer)
	}
}

// clearSnapshotCachesLocked drops what the transaction cached from its
// snapshot.
func (tx *BadgerTransaction) clearSnapshotCachesLocked() {
	tx.clearIndexRepairLabelProbesLocked()
	tx.indexesPublished, tx.unpublished = false, nil
	tx.snapshotEquality = nil
	tx.snapshotLabelNodes = nil
	tx.snapshotProjectedLabelNodes = nil
	tx.snapshotLabelPopulationBytes = 0
	tx.snapshotOutgoingAdjacency.clear()
	tx.snapshotIncomingAdjacency.clear()
	tx.snapshotLabelPrefixNodes = nil
	tx.snapshotLabelPrefixNodeBytes = nil
	tx.snapshotLabelPrefixBytes = 0
	tx.snapshotPrefixNodeByID = nil
	tx.snapshotLabelNodeByID = nil
	tx.snapshotNodeLabels = nil
	tx.snapshotNodeLabelBytes = 0
	tx.snapshotPrefixNodeBytesByID = nil
	tx.snapshotPrefixNodeOrder = nil
	tx.snapshotPrefixNodeBytes = 0
	tx.snapshotEdgeByID = nil
	tx.snapshotEdgeBytesByID = nil
	tx.snapshotEdgeOrder = nil
	tx.snapshotEdgeBytes = 0
}

// releaseSnapshotReaderLocked ends the transaction's registration as an
// active snapshot reader. Commit calls it once conflict validation has
// passed, since nothing after that reads at the snapshot; close calls it
// otherwise.
func (tx *BadgerTransaction) releaseSnapshotReaderLocked() {
	if tx.snapshotDeregister != nil {
		tx.snapshotDeregister()
		tx.snapshotDeregister = nil
	}
}

// Namespace returns the database namespace this transaction is pinned to,
// or "" if no namespaced write has been recorded yet. Once set, every
// subsequent write must share this namespace.
func (tx *BadgerTransaction) Namespace() string {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.namespace
}

// SetNamespace eagerly pins the transaction to ns. Callers that already
// know the target namespace at BeginTransaction time (the cypher executor's
// transactionStorageWrapper, for example) use this to fail fast on misrouted
// writes instead of waiting for the first prefixed mutation. Returns an
// error if the transaction is already pinned to a different namespace.
//
// SetNamespace deliberately does not call ensureOperationAllowedLocked
// before the namespace bind: lifecycle expiration is meaningless for a
// transaction that has not yet registered against any namespace. We only
// require Status==active.
func (tx *BadgerTransaction) SetNamespace(ns string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.Status != TxStatusActive {
		if tx.closedErr != nil {
			return tx.closedErr
		}
		return ErrTransactionClosed
	}
	if ns == "" {
		return localizedError(localization.StorageTransactionNamespaceRequired(), nil)
	}
	if tx.namespace != "" && tx.namespace != ns {
		return localizedError(localization.StorageTransactionCrossNamespace(tx.namespace, ns), ErrCrossNamespaceTransaction)
	}
	if tx.engine != nil {
		if err := tx.engine.pendingNamespaceConflict(ns); err != nil {
			return err
		}
	}

	if tx.namespace == "" {
		tx.namespace = ns
		if err := tx.refreshReadVersionForNamespaceLocked(); err != nil {
			tx.namespace = ""
			return err
		}
	}
	return nil
}

// pinNamespaceFromIDLocked extracts the namespace from a prefixed entity ID
// and either pins the transaction (first write) or asserts that the new ID
// shares the existing pin (subsequent writes). Caller must hold tx.mu.
//
// IDs without a namespace prefix are rejected: the storage layer requires
// every transactional write to carry a "<db>:<id>" prefix.
func (tx *BadgerTransaction) pinNamespaceFromIDLocked(id string) error {
	ns, _, ok := ParseDatabasePrefix(id)
	if !ok {
		return localizedError(localization.StorageTransactionIDNamespaceRequired(id), nil)
	}
	if tx.engine != nil {
		if err := tx.engine.pendingNamespaceConflict(ns); err != nil {
			return err
		}
	}

	if tx.namespace == "" {
		tx.namespace = ns
		if err := tx.refreshReadVersionForNamespaceLocked(); err != nil {
			tx.namespace = ""
			return err
		}
		return nil
	}
	if tx.namespace != ns {
		return localizedError(localization.StorageTransactionCrossNamespace(tx.namespace, ns), ErrCrossNamespaceTransaction)
	}
	return nil
}

// pinEdgeNamespaceLocked asserts that an edge's three identifiers — its own
// ID, StartNode, and EndNode — share a single namespace, then pins the
// transaction to that namespace. An edge whose endpoints live in different
// namespaces is rejected even if no other writes have happened in this
// transaction yet, because such an edge could never satisfy the
// per-namespace MVCC ordering invariant. Caller must hold tx.mu.
func (tx *BadgerTransaction) pinEdgeNamespaceLocked(edge *Edge) error {
	if err := tx.pinNamespaceFromIDLocked(string(edge.ID)); err != nil {
		return err
	}
	if edge.StartNode != "" {
		if err := tx.pinNamespaceFromIDLocked(string(edge.StartNode)); err != nil {
			return err
		}
	}
	if edge.EndNode != "" {
		if err := tx.pinNamespaceFromIDLocked(string(edge.EndNode)); err != nil {
			return err
		}
	}
	return nil
}

type transactionOperation uint8

const (
	transactionRead transactionOperation = iota
	transactionDataWrite
	transactionSchemaWrite
	transactionCoordinatorCommit
)

// clientOwnershipError is the atomic ownership check usable before waiting on
// tx.mu and again under that lock. Accepted native completion alone retains
// ownership after the client handle is detached.
func (tx *BadgerTransaction) clientOwnershipError(operation transactionOperation) error {
	if operation != transactionCoordinatorCommit && tx.clientDetached.Load() {
		return ErrTransactionClosed
	}
	return nil
}

// ensureOperationAllowedLocked owns lifecycle and operation admission. Only an
// accepted commit continuation may proceed after client detachment. Data and
// schema writes retain their exclusion and claim a writer before staging.
func (tx *BadgerTransaction) ensureOperationAllowedLocked(operation transactionOperation) error {
	if err := tx.clientOwnershipError(operation); err != nil {
		return err
	}
	if tx.Status != TxStatusActive {
		if tx.closedErr != nil {
			return tx.closedErr
		}
		return ErrTransactionClosed
	}
	if tx.engine != nil && tx.namespace != "" {
		if err := tx.engine.pendingNamespaceConflict(tx.namespace); err != nil {
			return err
		}
	}

	if !tx.snapshotReaderInfo.StartTime.IsZero() && tx.engine != nil {
		graceful, hard := tx.engine.evaluateSnapshotReader(tx.snapshotReaderInfo)
		if hard {
			tx.closeLocked(TxStatusRolledBack, true, ErrMVCCSnapshotHardExpired)
			return ErrMVCCSnapshotHardExpired
		}
		if graceful {
			tx.closeLocked(TxStatusRolledBack, true, ErrMVCCSnapshotGracefulCancel)
			return ErrMVCCSnapshotGracefulCancel
		}
	}
	switch operation {
	case transactionDataWrite:
		if tx.schemaTransaction {
			return mixedSchemaAndDataError(false)
		}
		return tx.admitWriteLocked()
	case transactionSchemaWrite:
		if len(tx.operations) > 0 {
			return mixedSchemaAndDataError(true)
		}
		if err := tx.admitWriteLocked(); err != nil {
			return err
		}
		tx.schemaTransaction = true
	}
	return nil
}

// TransactionValidationSetting selects one independent native validation policy.
type TransactionValidationSetting uint8

const (
	// DeferredConstraintValidation defers constraint checks until commit.
	DeferredConstraintValidation TransactionValidationSetting = iota
	// SkipCreateCommitHeadReload skips only the commit-time head reload for a
	// minted/UUID-shaped create; stored-inclusive identity checks remain required.
	SkipCreateCommitHeadReload
)

// SetValidationSetting changes one policy without resetting the other. For
// example, tx.SetValidationSetting(DeferredConstraintValidation, true) defers
// constraints; tx.SetValidationSetting(SkipCreateCommitHeadReload, true) selects
// the minted-create optimization. Closed transactions reject either request.
func (tx *BadgerTransaction) SetValidationSetting(setting TransactionValidationSetting, enabled bool) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return err
	}
	switch setting {
	case DeferredConstraintValidation:
		tx.deferConstraintValidation = enabled
	case SkipCreateCommitHeadReload:
		tx.skipCreateExistenceCheck = enabled
	default:
		return fmt.Errorf("invalid transaction validation setting: %d", setting)
	}
	return nil
}

// SetImplicit marks this transaction as implicit (auto-opened by the executor
// for a single Cypher statement, no user BEGIN). Implicit transactions skip
// the per-Commit engine.Sync() because the Bolt session end and the async
// flush loop coalesce durability for them.
func (tx *BadgerTransaction) SetImplicit(implicit bool) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return err
	}
	tx.commitMode = CommitModeExplicit
	if implicit {
		tx.commitMode = CommitModeImplicit
	}
	return nil
}

func (tx *BadgerTransaction) bufferSet(key []byte, value []byte) {
	keyStr := string(key)
	// Remove from deletes if it was marked for deletion
	delete(tx.pendingDeletes, keyStr)
	// Buffer the write (copy value to avoid aliasing)
	valueCopy := make([]byte, len(value))
	copy(valueCopy, value)
	tx.pendingWrites[keyStr] = valueCopy
}

// bufferDelete buffers a delete operation to be applied at commit time.
// If the key was previously buffered for write, it's removed from writes.
func (tx *BadgerTransaction) bufferDelete(key []byte) {
	keyStr := string(key)
	// Remove from writes if it was buffered
	delete(tx.pendingWrites, keyStr)
	// Mark for deletion
	tx.pendingDeletes[keyStr] = true
}

// bufferSetEdgeBetweenIndexes stages both exact relationship lookup indexes.
// Allocates numeric IDs for endpoints + edge via the engine's id
// dictionary. Any allocation failure propagates as a returned error.
func (tx *BadgerTransaction) bufferSetEdgeBetweenIndexes(edge *Edge) error {
	startNum, err := resolveOrAllocateNumericIDInTxn(tx.engine.idDict, tx.staged(), NodeID(edge.StartNode))
	if err != nil {
		return err
	}
	endNum, err := resolveOrAllocateNumericIDInTxn(tx.engine.idDict, tx.staged(), NodeID(edge.EndNode))
	if err != nil {
		return err
	}
	edgeNum, err := resolveOrAllocateNumericIDInTxn(tx.engine.idDict, tx.staged(), EdgeID(edge.ID))
	if err != nil {
		return err
	}
	tx.bufferSet(edgeBetweenIndexKey(startNum, endNum, edge.Type, edgeNum), []byte(edge.ID))
	tx.bufferSet(edgeBetweenHeadKey(startNum, endNum, edge.Type), []byte(edge.ID))
	return nil
}

// bufferDeleteEdgeBetweenIndexes stages set removal and conservatively clears
// the head so later reads can self-heal from the set or legacy outgoing index.
// A missing numID means no index entry exists — nothing to delete.
func (tx *BadgerTransaction) bufferDeleteEdgeBetweenIndexes(edge *Edge) {
	startNum, sOK := tx.engine.idDict.lookupNodeNumID(edge.StartNode)
	endNum, eOK := tx.engine.idDict.lookupNodeNumID(edge.EndNode)
	edgeNum, edgeOK := tx.engine.idDict.lookupEdgeNumID(edge.ID)
	if !sOK || !eOK || !edgeOK {
		return
	}
	tx.bufferDelete(edgeBetweenIndexKey(startNum, endNum, edge.Type, edgeNum))
	tx.bufferDelete(edgeBetweenHeadKey(startNum, endNum, edge.Type))
}

// flushBufferedWrites applies all buffered writes and deletes through the
// commit writer w (see Commit). Each key is its own unit, so the buffered
// writes may span any number of Badger batches.
func (tx *BadgerTransaction) flushBufferedWrites(ctx context.Context, w *batchWriter) error {
	if tx.commitW != nil {
		// The writer's publication capture decodes chunk values through
		// this transaction's memo (embeddingChunkDecodes).
		tx.commitW.chunkDecodes = &tx.chunkDecodes
	}
	// Apply deletes first (in case a key is both written and deleted, delete wins)
	for keyStr := range tx.pendingDeletes {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := []byte(keyStr)
		if tx.commitW != nil {
			tx.commitW.rawCache.add(tx.engine, key, tx.pendingWrites[keyStr])
		}
		if err := w.write(ctx, func(txn *badger.Txn) error { return txn.Delete(key) }); err != nil {
			return fmt.Errorf("flushing delete for key %s: %w", keyStr, err)
		}
	}

	// Apply writes (only keys that weren't deleted)
	for keyStr, value := range tx.pendingWrites {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Skip if this key was also deleted (delete wins)
		if tx.pendingDeletes[keyStr] {
			continue
		}
		key := []byte(keyStr)
		if tx.commitW != nil {
			tx.commitW.rawCache.add(tx.engine, key, tx.pendingWrites[keyStr])
		}
		if err := w.write(ctx, func(txn *badger.Txn) error {
			return tx.engine.setKeyWithPendingHint(txn, key, value)
		}); err != nil {
			return fmt.Errorf("flushing write for key %s: %w", keyStr, err)
		}
	}

	// Clear buffers after successful flush
	tx.pendingWrites = make(map[string][]byte)
	tx.pendingDeletes = make(map[string]bool)

	return nil
}

// CreateNode adds a node to the transaction with constraint validation.
// REQUIRES: node.ID must be prefixed with namespace (e.g., "nornic:node-123").
// This enforces that all nodes are namespaced at the storage layer.
func (tx *BadgerTransaction) CreateNode(ctx context.Context, node *Node) (NodeID, error) {
	return tx.createNode(ctx, node, false)
}

// CreateMintedNode is CreateNode for a node whose ID the caller minted for
// this create from a random UUID, as Cypher CREATE and MERGE do. No stored
// entity, visible or hidden, can hold such an ID, so storage is not read for
// one. A stable or imported ID, UUID-shaped or not, takes CreateNode.
func (tx *BadgerTransaction) CreateMintedNode(ctx context.Context, node *Node) (NodeID, error) {
	return tx.createNode(ctx, node, true)
}

func (tx *BadgerTransaction) createNode(ctx context.Context, node *Node, minted bool) (NodeID, error) {
	if err := tx.mu.LockContext(ctx); err != nil {
		return "", err
	}
	defer tx.mu.Unlock()

	if err := tx.ensureOperationAllowedLocked(transactionDataWrite); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	tx.rememberConstraintAdmissionLocked(ctx)

	// Enforce namespace prefix at storage layer and pin the transaction to a
	// single namespace; cross-namespace writes break per-database MVCC
	// counters and per-namespace lifecycle bookkeeping.
	if _, err := tx.engine.admitCreatedNode(node, tx); err != nil {
		return "", err
	}
	// The write uses its key names now; it encodes them only at commit.
	tx.engine.NotePropertyKeysInNamespace(tx.namespace, node.Properties)

	// Validate constraints BEFORE writing. The caller's context owns this
	// staging preparation read, so a canceled statement stages nothing.
	if !tx.deferConstraintValidation {
		if err := tx.validateNodeConstraints(ctx, node); err != nil {
			return "", err
		}
	}

	// Check for duplicates in pending
	if _, exists := tx.pendingNodes[node.ID]; exists {
		return "", ErrAlreadyExists
	}

	// CREATE identity is physical, not visibility-based. A suppressed node
	// still occupies its ID and must reject every CREATE route, including the
	// write-behind bulk/implicit paths, unless the ID was minted for it.
	fresh := minted
	if imported := tx.offlineImport; imported != nil {
		if _, exists := imported.nodes[node.ID]; exists {
			return "", ErrAlreadyExists
		}
		fresh = true
	}
	if _, deleted := tx.deletedNodes[node.ID]; !deleted && !fresh {
		_, err := tx.getCommittedNodeLocked(ctx, node.ID)
		if err == nil {
			return "", ErrAlreadyExists
		}
		if err != ErrNotFound {
			return "", fmt.Errorf("checking node existence: %w", err)
		}
	}

	// PERFORMANCE OPTIMIZATION: Buffer all writes and flush at commit time
	// This batches all writes together for better performance while maintaining ACID guarantees

	// Stamp creation times before encoding, as direct engine creation does (#1228).
	// Author: NOR-288/NOR-292 lane (Codex), 2026-10-27. Accepted replay
	// materializes an image, including zero timestamps, rather than a new create.
	if !tx.acceptedApplication {
		initializeCreationTimes(&node.CreatedAt, &node.UpdatedAt)
	}
	if !fresh {
		tx.recordReusedNumericID(bufferedNodeEntity, string(node.ID))
	}
	// Serialize node (may store embeddings separately if too large)
	_, embeddingsSeparate, err := tx.engine.writeCreatedNode(tx.badgerTx, tx.staged(), nodeKey(node.ID), node)
	if err != nil {
		return "", err
	}

	if embeddingsSeparate {
		if err := tx.bufferNodeChunksLocked(node); err != nil {
			return "", err
		}
	}

	tx.bufferAdjustNodeLabelCounts(tx.namespace, nil, node.Labels)
	tx.pendingNodeCountDelta++

	// Add to pending embeddings index if needed
	if tx.engine.shouldIndexPendingEmbed(node) {
		tx.bufferSet(pendingEmbedKey(node.ID), []byte{})
	}

	// Track for read-your-writes and constraint validation
	nodeCopy := copyNode(node)
	tx.pendingNodeChangedLocked(tx.pendingNodes[node.ID], nodeCopy)
	tx.pendingNodes[node.ID] = nodeCopy
	delete(tx.deletedNodes, node.ID)

	tx.operations = append(tx.operations, Operation{
		Type:      OpCreateNode,
		Timestamp: time.Now(),
		NodeID:    node.ID,
		Node:      nodeCopy,
		// FreshID lets the commit skip the head reload once absence of
		// a prior head is established by minting or fresh-store import.
		FreshID: tx.skipCreateExistenceCheck && fresh,
	})

	return node.ID, nil
}

func (tx *BadgerTransaction) updateGraphNode(ctx context.Context, updateRequest NodeUpdateRequest, privateInput bool) error {
	node, policy := updateRequest.After, updateRequest.Policy
	if policy > StoredNodeImages {
		return ErrInvalidData
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	if err := tx.ensureOperationAllowedLocked(transactionDataWrite); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx.rememberConstraintAdmissionLocked(ctx)

	if node == nil || node.ID == "" {
		return ErrInvalidID
	}
	if err := tx.pinNamespaceFromIDLocked(string(node.ID)); err != nil {
		return err
	}
	tx.engine.NotePropertyKeysInNamespace(tx.namespace, node.Properties)

	// Validate constraints. The caller's context owns this staging
	// preparation read, as it does for CreateNode.
	if !tx.deferConstraintValidation {
		if err := tx.validateNodeConstraints(ctx, node); err != nil {
			return err
		}
	}

	// A node this transaction deleted stays deleted: as in Neo4j, a write
	// to it changes nothing (DETACH DELETE n WITH n SET n.q = 1, #907).
	// Writing it would bring it back without counting it.
	if _, deleted := tx.deletedNodes[node.ID]; deleted {
		return nil
	}
	if before := updateRequest.Before; before != nil && tx.writesOldImageLocked(bufferedNodeEntity, string(node.ID), before.IsWriteOwnedReadOrigin()) {
		return localizedError(localization.StorageTransactionNodeChanged(string(node.ID)), ErrConflict)
	}

	committedImage := policy == StoredNodeImages

	// Check if node exists
	var oldNode *Node
	anchorEligible := false
	createOpIdx := -1
	pending, priorStaged := tx.pendingNodes[node.ID]
	if priorStaged {
		// Pending images already belong to the transaction. Later writes
		// replace the image, so earlier operations may keep it as-is.
		oldNode = pending
		createOpIdx = tx.pendingCreateNodeOperationIndexLocked(node.ID)
	} else {
		var err error
		oldNode, err = tx.readWriteTargetLocked(ctx, node.ID)
		if err == ErrNotFound {
			if updateRequest.Before != nil {
				return localizedError(localization.StorageTransactionNodeChanged(string(node.ID)), ErrConflict)
			}
			return tx.missingWriteTargetLocked(bufferedNodeEntity, string(node.ID))
		}
		if err != nil {
			return fmt.Errorf("reading node: %w", err)
		}
		anchorEligible = true
		if err := tx.enrollCommittedWriteLocked(nodeKey(node.ID), "node"); err != nil {
			return err
		}
	}

	// Direct Engine updates historically treat zero times as missing defaults.
	// Keep this at the actual stored predecessor owner so WAL preparation and
	// direct observed writes agree, without trusting a caller's Before metadata.
	// Explicit frames and authoritative images retain their exact supplied times.
	if tx.commitMode == CommitModeDirect && policy == ClientNodeEdits && (node.CreatedAt.IsZero() || node.UpdatedAt.IsZero()) {
		if node == updateRequest.Before {
			// A no-change lock write may reuse its read image as After. Preserve the
			// immutable observation when filling a missing timestamp.
			after := *node
			node = &after
		}
		if node.CreatedAt.IsZero() {
			node.CreatedAt = oldNode.CreatedAt
		}
		if node.UpdatedAt.IsZero() {
			node.UpdatedAt = time.Now()
		}
	}

	// Validate policy constraints as part of the same staging preparation.
	if !tx.deferConstraintValidation && !labelsEqual(node.Labels, oldNode.Labels) {
		if err := tx.validatePolicyOnNodeLabelChange(ctx, node, oldNode); err != nil {
			return err
		}
	}
	if !committedImage {
		node = carryStoredNamedEmbeddings(node, oldNode, updateRequest.PreserveStoredNamedEmbeddings)
	}

	var replaceEmbeddingRange, carriedVectors bool
	body := node
	var err error
	if !committedImage {
		body, replaceEmbeddingRange, carriedVectors, err = tx.reconcileManagedEmbeddingsLocked(ctx, oldNode, node, privateInput)
		if err != nil {
			return err
		}
	}

	// Buffer updated node write
	nodeBytes, embeddingsSeparate, err := tx.engine.encodeNodeInTxn(tx.badgerTx, namespaceForNodeID(node.ID), body)
	if err != nil {
		return localizedError(localization.StorageClientNodeEncodeFailed(err), err)
	}
	_, dropped := tx.droppedEmbeddings[node.ID]
	invalidated := dropped && len(node.ChunkEmbeddings) == 0 && node.EmbedMeta == nil
	// Oversized carried vectors always use the same separate chunk keys.
	// When the new body takes ownership, remove just the old metadata
	// after encoding succeeds, leaving the verified chunks in place.
	// Smaller vectors can change layouts as properties change.
	reuseSeparateChunks := carriedVectors && chunkEmbeddingsExceedInlineBudget(node.ChunkEmbeddings)
	if replaceEmbeddingRange && reuseSeparateChunks {
		tx.bufferDelete(embeddingMetaKey(node.ID))
	} else if committedImage || replaceEmbeddingRange || (embeddingsSeparate && body == node && !reuseSeparateChunks) || invalidated {
		if invalidated && !committedImage && !replaceEmbeddingRange {
			// The normal reconciliation owner already cleared committed keys.
			tx.clearPendingNodeEmbeddingRangeLocked(node.ID)
		} else if err := tx.clearNodeEmbeddingRangeLocked(ctx, node.ID); err != nil {
			return err
		}
		if embeddingsSeparate && body == node {
			if err := tx.bufferNodeChunksLocked(node); err != nil {
				return err
			}
		}
	}

	key := nodeKey(node.ID)
	// The codec returns an owned frame. Stage it as-is, just as for creates.
	if err := tx.staged().Set(key, nodeBytes); err != nil {
		return err
	}

	// Update label indexes if changed
	oldLabelSet := make(map[string]bool)
	for _, label := range oldNode.Labels {
		oldLabelSet[label] = true
	}

	newLabelSet := make(map[string]bool)
	for _, label := range node.Labels {
		newLabelSet[label] = true
		if !oldLabelSet[label] {
			// New label - buffer index write
			indexKey, err := tx.engine.labelIndexKeyString(tx.staged(), label, node.ID)
			if err != nil {
				return fmt.Errorf("label index: %w", err)
			}
			tx.bufferSet(indexKey, []byte{})
		}
	}

	// Remove old labels (lookup-only — they must have existed at write time)
	for _, label := range oldNode.Labels {
		if !newLabelSet[label] {
			indexKey := tx.engine.labelIndexKeyStringLookup(label, node.ID)
			if indexKey == nil {
				continue
			}
			tx.bufferDelete(indexKey)
		}
	}
	tx.bufferAdjustNodeLabelCounts(tx.namespace, oldNode.Labels, node.Labels)
	// The positional (label, type) counters of the node's relationships follow
	// its labels at commit (derivePositionalCountDeltasLocked), from the
	// relationships stored at it then.

	// Track for read-your-writes
	chunks := oldNode.ChunkEmbeddings
	if !carriedVectors {
		chunks = copyChunkVectors(node.ChunkEmbeddings)
	}
	nodeCopy := privateImage(node, chunks, oldNode.Properties)
	if body != node {
		// The codec promoted a body-only image; the pending full image must
		// carry the same stored origin, including when it carries vectors.
		nodeCopy.markStored()
	}
	tx.pendingNodeChangedLocked(tx.pendingNodes[node.ID], nodeCopy)
	tx.pendingNodes[node.ID] = nodeCopy
	if len(node.ChunkEmbeddings) > 0 && len(node.ChunkEmbeddings[0]) > 0 {
		tx.bufferDelete(pendingEmbedKey(node.ID))
	} else if tx.engine.shouldIndexPendingEmbed(node) {
		tx.bufferSet(pendingEmbedKey(node.ID), []byte{})
	} else {
		tx.bufferDelete(pendingEmbedKey(node.ID))
	}

	if createOpIdx >= 0 {
		tx.operations[createOpIdx].Node = nodeCopy
		tx.operations[createOpIdx].Timestamp = time.Now()
		return nil
	}

	// Predecessor validation reads labels and properties from the caller's
	// immutable observation. Keep its provenance without retaining the
	// caller's vectors or embedding publication state. An observation of the
	// very version staging read is that predecessor: one image serves both.
	var observed *Node
	if before := updateRequest.Before; before != nil && !(anchorEligible && before.readsSameStoredBody(oldNode)) {
		observed = &Node{ID: before.ID, Labels: before.Labels, Properties: before.Properties}
		observed.SetRuntimeMetadata(before.RuntimeMetadata())
	}
	tx.operations = append(tx.operations, Operation{
		Type:               OpUpdateNode,
		Timestamp:          time.Now(),
		NodeID:             node.ID,
		Node:               nodeCopy,
		OldNode:            oldNode,
		nodeObservedBefore: observed,
		nodeAnchorEligible: anchorEligible,
	})

	return nil
}

// scanCommittedEmbeddingKeysLocked visits the embedding keys of nodeID as of
// the transaction's snapshot. The transaction's own
// writes are buffered (pendingWrites / pendingDeletes) and reach badgerTx only
// at commit, so the snapshot view reads the same keys as an iterator over
// badgerTx; but a badgerTx iterator also merges badgerTx's pending writes
// (MVCC history archives written during the transaction), which Badger
// sorts every time an iterator opens. Deleting N nodes in one transaction
// opened 2-3 iterators per node over up to N such writes: quadratic (#703).
// The callback owns each key and may retain it in the buffered write set.
func (tx *BadgerTransaction) scanCommittedEmbeddingKeysLocked(ctx context.Context, nodeID NodeID, visit func(key []byte) error) error {
	return tx.withSnapshotViewLocked(func(view *badger.Txn) error {
		absent, err := tx.embeddingAbsence.recordsAbsent(ctx, view)
		if err != nil || absent {
			return err
		}
		return visitEmbeddingKeys(view, nodeID, visit)
	})
}

// incidentEdgesLocked returns every relationship that connects nodeID as the
// transaction sees storage, each once: its own pending relationships, the
// write-behind buffer's acknowledged ones and the committed adjacency, less
// those the transaction or an acknowledged buffered commit deleted.
//
// It is the transaction's one reader of a node's relationships for integrity
// work: a node delete's cascade (executeNodeDeletion), a non-DETACH delete's
// commit check (resolveConnectedDeletesLocked) and the DELETE checks above the
// transaction (IncidentEdges). The shared adjacent-edge reader also gives the
// commit the relationships stored at a node it relabels. So it
// reads storage, not the visibility layer:
// a relationship that on-demand suppression or knowledge-policy decay hides
// from reads still connects its endpoints, and a delete that skipped it left
// it dangling. Bodies come from the stored records, as the engine's own
// cascade reads them (nodeDeletionEdges).
func (tx *BadgerTransaction) incidentEdgesLocked(ctx context.Context, nodeID NodeID, headers bool) ([]*Edge, error) {
	var edges []*Edge
	var projection []compactEdgeProjection
	if headers {
		projection = []compactEdgeProjection{{AnyEndpoints: true, Include: map[string]struct{}{}}}
	}
	listed := make(map[EdgeID]struct{})
	include := func(edge *Edge) {
		listed[edge.ID] = struct{}{}
		edges = append(edges, edge)
	}
	skip := func(edgeID EdgeID) bool {
		if _, rewritten := tx.pendingEdges[edgeID]; rewritten {
			return true
		}
		if _, ok := listed[edgeID]; ok {
			return true
		}
		// The transaction's deletes are buffered until commit, so a
		// multi-node DETACH DELETE meets the same relationship from each
		// endpoint.
		if _, deleted := tx.deletedEdges[edgeID]; deleted {
			return true
		}
		return false
	}

	// Relationships this transaction created or rewrote: the committed index
	// does not list the new ones (#741).
	pending, err := tx.pendingAdjacencyLocked(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	for edgeID, edge := range pending {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, deleted := tx.deletedEdges[edgeID]; !deleted {
			include(edge)
		}
	}

	// Buffered transactions read committed state through the same capture
	// owner as engine adjacency. Overlay selection and committed IDs must
	// not straddle replay/retirement. Transaction-local rewrites and deletes
	// still take precedence over that captured stored view.
	// A node whose write lock is held reads committed incidence after a
	// later commit as well (NOR-213), including during delete preparation.
	if tx.engine.writeBehind != nil || tx.readsLockedAdjacencyLatestLocked(nodeID) {
		incident, err := readAdjacentEdges(ctx, tx.engine, AdjacentEdgeRead{Direction: AdjacentBoth, Node: nodeID, Headers: headers}, nil, storedRead)
		if err != nil {
			return nil, err
		}
		for _, edge := range incident {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !skip(edge.ID) {
				include(copyEdge(edge))
			}
		}
		return edges, nil
	}

	committed := func(index, bodies *badger.Txn) error {
		var edgeIDs []EdgeID
		for _, prefix := range [...][]byte{tx.engine.outgoingIndexPrefixString(nodeID), tx.engine.incomingIndexPrefixString(nodeID)} {
			// Lookup-only: a missing numID means no relationship was
			// ever indexed there.
			if prefix == nil {
				continue
			}
			opts := badgerIteratorOptions()
			opts.Prefix = prefix
			it := index.NewIterator(opts)
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				if err := ctx.Err(); err != nil {
					it.Close()
					return err
				}
				edgeNum, ok := extractEdgeNumIDFromOutgoingKey(it.Item().Key())
				if !ok {
					continue
				}
				if edgeID, ok := tx.engine.idDict.lookupEdgeIDByNum(edgeNum); ok {
					edgeIDs = append(edgeIDs, edgeID)
				}
			}
			it.Close()
		}
		for _, edgeID := range edgeIDs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if skip(edgeID) {
				continue
			}
			edge, err := tx.engine.loadEdgeForAdjacencyTombstoneInTxn(bodies, edgeID, projection...)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			include(edge)
		}
		return nil
	}
	// The index is read through the snapshot view, not badgerTx: a badgerTx
	// iterator also merges the transaction's MVCC history archives, which
	// Badger sorts every time an iterator opens, and deleting N nodes opened
	// iterators over up to N of them per node (#703). Bodies are read through
	// badgerTx, so a peer's change to one conflicts with this transaction.
	err = tx.withSnapshotViewLocked(func(view *badger.Txn) error {
		return committed(view, tx.badgerTx)
	})
	return edges, err
}

// bufferRemoveEdgeBookkeepingBuffered buffers an edge's primary-key and index
// deletions, marks it deleted, removes it from the pending set, and adjusts the
// per-type counter, for each relationship a node delete cascades
// (incidentEdgesLocked): committed, buffered or staged (#741) alike. The
// delete's operation records the relationship (its DeletedEdgeFacts) for the
// positional counters, which the commit derives.
func (tx *BadgerTransaction) bufferRemoveEdgeBookkeepingBuffered(edge *Edge) {
	tx.bufferDelete(edgeKey(edge.ID))
	if outKey := tx.engine.outgoingIndexKeyStringLookup(edge.StartNode, edge.ID); outKey != nil {
		tx.bufferDelete(outKey)
	}
	if inKey := tx.engine.incomingIndexKeyStringLookup(edge.EndNode, edge.ID); inKey != nil {
		tx.bufferDelete(inKey)
	}
	if typeKey := tx.engine.edgeTypeIndexKeyStringLookup(edge.Type, edge.ID); typeKey != nil {
		tx.bufferDelete(typeKey)
	}
	tx.bufferDeleteEdgeBetweenIndexes(edge)

	tx.deletedEdges[edge.ID] = struct{}{}
	tx.removePendingEdgeLocked(edge.ID)

	tx.bufferAdjustEdgeTypeCount(namespaceForEdgeID(edge.ID), edge.Type, -1)
}

// DeleteGraphNode stages node deletion using the selected relationship policy.
// CascadeEdges removes all incident relationships. RejectConnected defers the
// connectivity check until commit so later clauses may remove relationships.
// Until then the node is absent from scans but remains a relationship endpoint.
// Invalid modes return ErrInvalidData without changing the transaction.
//
// Examples:
//
//	tx.DeleteGraphNode(ctx, id, CascadeEdges) // DETACH DELETE
//	tx.DeleteGraphNode(ctx, id, RejectConnected) // DELETE
func (tx *BadgerTransaction) DeleteGraphNode(ctx context.Context, nodeID NodeID, mode NodeDeletionMode) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	if err := tx.ensureOperationAllowedLocked(transactionDataWrite); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if mode != CascadeEdges && mode != RejectConnected {
		return ErrInvalidData
	}
	if nodeID == "" {
		return ErrInvalidID
	}
	if err := tx.pinNamespaceFromIDLocked(string(nodeID)); err != nil {
		return err
	}
	// A node this transaction already deleted is gone, as a read of it
	// reports: deleting it again changes nothing (#827).
	if _, deleted := tx.deletedNodes[nodeID]; deleted {
		return ErrNotFound
	}
	if err := tx.materializeDeferredEdgesLocked(ctx); err != nil {
		return err
	}

	// Capture old node state for constraint bookkeeping (e.g., unique value unregister).
	var oldNode *Node
	if pending, exists := tx.pendingNodes[nodeID]; exists {
		// As in updateGraphNode, the pending image belongs to the transaction.
		oldNode = pending
	} else {
		var err error
		oldNode, err = tx.readWriteTargetLocked(ctx, nodeID)
		if err == ErrNotFound {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if err := tx.enrollCommittedWriteLocked(nodeKey(nodeID), "node"); err != nil {
			return err
		}
	}

	if mode == RejectConnected {
		if tx.connectedDeletes == nil {
			tx.connectedDeletes = make(map[NodeID]*Node)
		}
		tx.connectedDeletes[nodeID] = oldNode
		tx.deletedNodes[nodeID] = struct{}{}
		return nil
	}
	result, err := tx.engine.executeNodeDeletion(ctx, tx.staged(), nodeID, oldNode)
	if err != nil {
		return err
	}
	tx.recordNodeDeletionLocked(nodeID, result)
	return nil
}

// enrollCommittedWriteLocked adds key, the primary key of a committed node or
// relationship this transaction updates or deletes, to Badger's conflict
// set. Snapshot body reads use a separate view, so without it a peer that
// commits the same key after this transaction's snapshot validation and
// before its Badger commit would be overwritten or deleted, and both
// transactions would commit. A missing key still enrolls the read.
func (tx *BadgerTransaction) enrollCommittedWriteLocked(key []byte, kind string) error {
	if tx.entityLocks.latest != 0 {
		// An entity read as last committed under its write lock was committed
		// after this transaction's Badger snapshot; the lock, held through the
		// commit, keeps a peer from writing its key instead.
		entity := bufferedNodeEntity
		if kind == "edge" {
			entity = bufferedEdgeEntity
		}
		if tx.readsLatestLocked(entity, string(key[1:])) {
			return nil
		}
	}
	if _, err := tx.readBodyItemLocked(tx.badgerTx, key); err != nil && err != badger.ErrKeyNotFound {
		return fmt.Errorf("tracking %s write conflict: %w", kind, err)
	}
	return nil
}

// recordNodeDeletionLocked owns the staged deletion's pending-state and
// Operation publication after the common physical/staged kernel succeeds.
func (tx *BadgerTransaction) recordNodeDeletionLocked(nodeID NodeID, result nodeDeletionResult) {
	tx.pendingNodeCountDelta--
	tx.pendingNodeChangedLocked(tx.pendingNodes[nodeID], nil)
	delete(tx.pendingNodes, nodeID)
	tx.deletedNodes[nodeID] = struct{}{}
	// History reads cascaded bodies at materialization. Index publication projects
	// its own predecessor values at commit, so an open delete keeps no bodies.
	result.edges = nil
	operation := result.operation(nodeID)
	operation.Timestamp = time.Now()
	tx.operations = append(tx.operations, operation)
}

// IncidentEdges lists every relationship that connects nodeID as the
// transaction sees storage, those the visibility layer hides included
// (IncidentEdgeLister): the relationships a DETACH DELETE of the node
// removes, and the ones that keep a non-DETACH DELETE from removing it.
//
// It is a bulk read, so ctx is the caller's: it admits the transaction's read
// lock and the enumeration polls it, so a canceled or expired request returns
// its own error and no partial relationship list, and the enumeration stops
// instead of materializing the rest.
//
// Admission is cancellable as the transaction's other context-carrying
// admission is: a request canceled or expired while it waits for another
// holder returns its own error instead of waiting for that holder to finish.
// The holder is never preempted, and a canceled waiter leaves no hold behind.
// The transaction's own state keeps its precedence: a released client reports
// ErrTransactionClosed even for a canceled request, and once the read is
// admitted the locked lifecycle guard runs before anything is read. This is
// the same ownership order PublishCommit uses at tx.mu.
func (tx *BadgerTransaction) IncidentEdges(ctx context.Context, nodeID NodeID) ([]*Edge, error) {
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return nil, err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, err
	}
	if err := tx.pinNamespaceFromIDLocked(string(nodeID)); err != nil {
		return nil, err
	}
	edges, err := tx.incidentEdgesLocked(ctx, nodeID, false)
	if err != nil {
		return nil, err
	}
	current := tx.readsLockedAdjacencyLatestLocked(nodeID)
	for i, edge := range edges {
		edges[i] = copyEdge(edge)
		tx.markWriteOwnedReadOriginLocked(edges[i])
		tx.noteDeliveredLocked(ctx, edges[i], nil, current)
	}
	return edges, nil
}

// CreateEdge adds an edge to the transaction.
func (tx *BadgerTransaction) CreateEdge(ctx context.Context, edge *Edge) error {
	return tx.bulkCreateEdges(ctx, []*Edge{edge}, false)
}

// CreateMintedEdge is CreateEdge for a relationship whose ID the caller
// minted for this create, as CreateMintedNode is for a node.
func (tx *BadgerTransaction) CreateMintedEdge(ctx context.Context, edge *Edge) error {
	return tx.bulkCreateEdges(ctx, []*Edge{edge}, true)
}

// EdgeCreateWasNoOp reports whether CreateEdge found a stored hidden
// predecessor and staged only a possible no-op candidate. Callers use this
// disposition to avoid premature CREATE stats; same-transaction writes may
// still complete the candidate image. The candidate never enters a visible
// read overlay, and commit is the sole identity decision.
func (tx *BadgerTransaction) EdgeCreateWasNoOp(id EdgeID) bool {
	if tx == nil {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	_, ok := tx.edgeCreateNoOps[id]
	return ok
}

// BulkCreateEdges buffers many edges in one pass, amortizing the lock, the
// lifecycle check, and — most importantly — the committed-node reads that
// check each endpoint and supply its labels. A batch of N edges that share K
// distinct endpoint nodes (K ≪ 2N in practice for graph fan-in/fan-out)
// reads K nodes instead of up to 2N.
//
// Every edge is checked as CreateEdge checks one (validateNewEdgeLocked)
// before any is buffered, so a rejected edge leaves the batch unwritten
// instead of the edges before it buffered, and each edge is then buffered as
// CreateEdge buffers one (bufferNewEdgeLocked).
func (tx *BadgerTransaction) BulkCreateEdges(ctx context.Context, edges []*Edge) error {
	return tx.bulkCreateEdges(ctx, edges, false)
}

// BulkCreateMintedEdges is BulkCreateEdges for relationships whose IDs the
// caller minted for this create (CreateMintedEdge).
func (tx *BadgerTransaction) BulkCreateMintedEdges(ctx context.Context, edges []*Edge) error {
	return tx.bulkCreateEdges(ctx, edges, true)
}

func (tx *BadgerTransaction) bulkCreateEdges(ctx context.Context, edges []*Edge, minted bool) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	if err := tx.ensureOperationAllowedLocked(transactionDataWrite); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx.rememberConstraintAdmissionLocked(ctx)
	if len(edges) == 0 {
		return nil
	}

	// Endpoints resolved for this batch, read once each from pendingNodes /
	// deletedNodes / committed-storage state.
	type endpoint struct {
		labels  []string
		visible bool
	}
	resolve := tx.visibleNodeLabelsLocked
	var batch map[EdgeID]bool
	var singleNoOp [1]bool
	noOps := singleNoOp[:]
	if len(edges) > 1 {
		endpoints := make(map[NodeID]endpoint, util.SafePreallocProduct(len(edges), 2))
		resolve = func(ctx context.Context, id NodeID) ([]string, bool, error) {
			if cached, ok := endpoints[id]; ok {
				return cached.labels, cached.visible, nil
			}
			// References may use an earlier validated member of this batch.
			// A hidden no-op candidate is not an admitted endpoint.
			if rel, ok := physicalEndpointEdge(id); ok {
				if admitted, earlier := batch[rel]; earlier {
					tx.engine.idDict.noteEdgeEndpoint(id)
					return nil, admitted, nil
				}
			}
			labels, visible, err := tx.visibleNodeLabelsLocked(ctx, id)
			if err != nil {
				return nil, false, err
			}
			endpoints[id] = endpoint{labels: labels, visible: visible}
			return labels, visible, nil
		}
		batch = make(map[EdgeID]bool, len(edges))
		noOps = make([]bool, len(edges))
	}
	for i, edge := range edges {
		noOp, err := tx.validateNewEdgeLocked(ctx, edge, resolve, batch, minted)
		if err != nil {
			return err
		}
		noOps[i] = noOp
		if batch != nil {
			batch[edge.ID] = !noOp
		}
	}
	for i, edge := range edges {
		if noOps[i] {
			tx.stageHiddenEdgeCreateLocked(edge)
			continue
		}
		if err := tx.bufferNewEdgeLocked(edge, minted); err != nil {
			return err
		}
	}
	return nil
}

// validateNewEdgeLocked checks that edge can be created in the transaction
// and returns whether it is a hidden-relationship no-op candidate: it is not
// nil and has an ID, its
// namespace pins, both endpoints are visible (endpoint; ErrNotFound
// otherwise), and no pending edge, edge earlier in the same batch or
// committed edge has its ID (ErrAlreadyExists). Storage is read for every ID
// but a minted one (CreateMintedEdge): stable imports may use UUID-shaped IDs
// too, so an ID's shape proves nothing.
func (tx *BadgerTransaction) validateNewEdgeLocked(ctx context.Context, edge *Edge, endpoint func(context.Context, NodeID) ([]string, bool, error), batch map[EdgeID]bool, minted bool) (noOp bool, err error) {
	// A nil edge is invalid data and an empty ID an invalid ID, as in the
	// engines' CreateEdge.
	if edge == nil {
		return false, ErrInvalidData
	}
	if edge.ID == "" {
		return false, ErrInvalidID
	}
	if err := tx.pinEdgeNamespaceLocked(edge); err != nil {
		return false, err
	}
	if _, exists := tx.pendingEdges[edge.ID]; exists {
		return false, ErrAlreadyExists
	}
	if _, exists := batch[edge.ID]; exists {
		return false, ErrAlreadyExists
	}
	if tx.offlineImport != nil {
		// Each successful edge create allocates its numeric ID in the
		// adjacency key builder. With no prior store or competing writers,
		// the dictionary covers every earlier chunk.
		if _, exists := tx.engine.idDict.lookupEdgeNumID(edge.ID); exists {
			return false, ErrAlreadyExists
		}
	}
	if _, deleted := tx.deletedEdges[edge.ID]; !deleted && !minted && tx.offlineImport == nil {
		existing, err := tx.getCommittedEdgeLocked(ctx, edge.ID)
		if err == nil {
			if !tx.engine.filterEntityByDecay(visibleRead, existing, DecayScoringTime()) {
				return false, ErrAlreadyExists
			}
			// A MERGE may add ON CREATE SET properties after CreateEdge. Defer
			// semantic identity to the commit owner, which sees that final staged
			// image. Until then this is a transaction-visible candidate only.
			return true, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return false, fmt.Errorf("checking edge existence: %w", err)
		}
	}
	_, visible, err := endpoint(ctx, edge.StartNode)
	if err != nil {
		return false, err
	}
	if !visible {
		return false, localizedError(localization.StorageTransactionStartNodeMissing(string(edge.StartNode)), tx.missingWriteTargetLocked(endpointEntity(edge.StartNode)))
	}
	_, visible, err = endpoint(ctx, edge.EndNode)
	if err != nil {
		return false, err
	}
	if !visible {
		return false, localizedError(localization.StorageTransactionEndNodeMissing(string(edge.EndNode)), tx.missingWriteTargetLocked(endpointEntity(edge.EndNode)))
	}
	return false, nil
}

// stageHiddenEdgeCreateLocked stores a hidden-ID CREATE candidate outside the
// ordinary pendingEdges overlay. Later writes address it by ID through
// UpdateEdge, while MATCH, MERGE matching and transaction reads continue to
// see the predecessor as hidden. Commit compares the final candidate with the
// stored predecessor.
func (tx *BadgerTransaction) stageHiddenEdgeCreateLocked(edge *Edge) {
	if tx.edgeCreateNoOps == nil {
		// Allocated on first use: ordinary transactions never stage one.
		tx.edgeCreateNoOps = make(map[EdgeID]*Edge, 1)
	}
	candidate := copyEdge(edge)
	tx.edgeCreateNoOps[edge.ID] = candidate
}

// sameEdgeCreateIdentityLocked is the product identity of an idempotent
// hidden-edge CREATE. ID equality is established by the conflict lookup. Type,
// endpoints and user properties are semantic. CreatedAt/UpdatedAt are write
// bookkeeping; Confidence, AutoGenerated and VisibilitySuppressed are
// derived/internal bookkeeping and are deliberately excluded so
// retry-generated metadata cannot turn an otherwise identical import into a
// replacement. stored is a decoded body, read from storage or from the
// write-behind overlay, which holds the same image, so the candidate's
// properties are compared as the codec would commit them
// (codecEdgeImageLocked): the same values must not differ only in their Go
// representation, such as a generic list against the typed slice storage
// decodes.
func (tx *BadgerTransaction) sameEdgeCreateIdentityLocked(stored, candidate *Edge) (bool, error) {
	if !sameEdgeIdentity(stored, candidate) {
		return false, nil
	}
	// nil and an allocated empty map are the same empty Neo4j property set.
	if len(stored.Properties) == 0 && len(candidate.Properties) == 0 {
		return true, nil
	}
	image, err := tx.codecEdgeImageLocked(candidate)
	if err != nil {
		return false, err
	}
	return (len(stored.Properties) == 0 && len(image.Properties) == 0) ||
		reflect.DeepEqual(stored.Properties, image.Properties), nil
}

// sameStoredEdgeIdentity compares decoded user images. Storage-normalized
// numeric/list values share the existing equality owner; generated timestamps
// and internal metadata do not turn a no-change property write into a conflict.
func sameStoredEdgeIdentity(before, current *Edge) bool {
	return sameEdgeIdentity(before, current) && sameStoredValue(before.Properties, current.Properties)
}

// sameEdgeIdentity owns the relationship kind/endpoints comparison shared by
// creation identity and mutation predecessor validation. Each caller retains
// its existing property-equality contract.
func sameEdgeIdentity(before, current *Edge) bool {
	return before != nil && current != nil && before.Type == current.Type &&
		before.StartNode == current.StartNode && before.EndNode == current.EndNode
}

// bufferNewEdgeLocked buffers a validated new edge: its record, its
// outgoing, incoming, type and edge-between index entries, its per-type
// counter, the read-your-writes copy and the create operation, from which the
// commit derives its positional counters.
func (tx *BadgerTransaction) bufferNewEdgeLocked(edge *Edge, minted bool) error {
	if !tx.acceptedApplication {
		initializeCreationTimes(&edge.CreatedAt, &edge.UpdatedAt)
	}
	tx.engine.NotePropertyKeysInNamespace(namespaceForEdgeID(edge.ID), edge.Properties)
	if !minted && tx.offlineImport == nil {
		tx.recordReusedNumericID(bufferedEdgeEntity, string(edge.ID))
	}
	delete(tx.cancelledEdgeWrites, edge.ID)
	_, recreated := tx.deletedEdges[edge.ID]
	if !recreated && len(edge.Properties) == 0 && !tx.engine.GetSchema().HasWriteRules() {
		if tx.deferredEdgeWrites == nil {
			tx.deferredEdgeWrites = make(map[EdgeID]struct{})
		}
		tx.deferredEdgeWrites[edge.ID] = struct{}{}
	} else if err := tx.bufferEdgePhysicalWritesLocked(edge); err != nil {
		return err
	}
	// A staged stored create has stored provenance even when encoding is deferred.
	edge.virtual = false
	// Derived per-type counter follows the index entry (issue #638).
	tx.bufferAdjustEdgeTypeCount(namespaceForEdgeID(edge.ID), edge.Type, 1)

	// Track for read-your-writes
	edgeCopy := copyEdge(edge)
	delete(tx.deletedEdges, edge.ID)
	tx.setPendingEdgeLocked(edgeCopy)
	tx.operations = append(tx.operations, Operation{
		Type:      OpCreateEdge,
		Timestamp: time.Now(),
		EdgeID:    edge.ID,
		Edge:      edgeCopy,
		// Minting and the exclusive fresh-store import both establish
		// that a prior head cannot exist.
		FreshID: tx.skipCreateExistenceCheck && (minted || tx.offlineImport != nil),
	})
	return nil
}

// UpdateEdge updates an existing edge within the transaction.
//
// This is required so Cypher can do CREATE ... SET r.prop = ... in a single query
// while using implicit/explicit transactions (writes must remain isolated until commit).
//
// Error contract:
//   - ErrNotFound: the edge does not exist at this transaction's snapshot
//     and is not live at latest-committed state either (never existed, or a
//     peer deleted it).
//   - ErrConflict ("edge <id> changed after transaction start"): the edge is
//     live at latest-committed state but was committed AFTER this
//     transaction began, so this transaction cannot update it. This is the
//     same retryable conflict shape checkEdgeWriteConflict produces at
//     commit time; callers (and Bolt clients, via
//     Neo.TransientError.Transaction.Outdated) should retry on a fresh
//     snapshot.
func (tx *BadgerTransaction) UpdateEdge(ctx context.Context, updateRequest EdgeUpdateRequest) error {
	edge := updateRequest.After
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	if edge == nil {
		return ErrInvalidData
	}
	if edge.ID == "" {
		return ErrInvalidID
	}
	if err := tx.ensureOperationAllowedLocked(transactionDataWrite); err != nil {
		return err
	}
	tx.rememberConstraintAdmissionLocked(ctx)
	if err := tx.materializeDeferredEdgeLocked(edge.ID); err != nil {
		return err
	}
	if err := tx.pinEdgeNamespaceLocked(edge); err != nil {
		return err
	}
	if _, deleted := tx.deletedEdges[edge.ID]; deleted {
		return ErrNotFound
	}
	if _, hiddenCreate := tx.edgeCreateNoOps[edge.ID]; hiddenCreate {
		// ON CREATE SET and later writes update only the candidate. If its final
		// semantic image differs, commit returns the permanent hidden-ID
		// conflict; if it is identical, no physical update is published.
		candidate := copyEdge(edge)
		tx.edgeCreateNoOps[edge.ID] = candidate
		return nil
	}
	if before := updateRequest.Before; before != nil && tx.writesOldImageLocked(bufferedEdgeEntity, string(edge.ID), before.IsWriteOwnedReadOrigin()) {
		return localizedError(localization.StorageTransactionEdgeChanged(string(edge.ID)), ErrConflict)
	}
	tx.engine.NotePropertyKeysInNamespace(tx.namespace, edge.Properties)

	// Load existing edge (pending or committed) for index maintenance.
	var oldEdge *Edge
	if pending, exists := tx.pendingEdges[edge.ID]; exists {
		oldEdge = copyEdge(pending)
	} else {
		var err error
		oldEdge, err = tx.getCommittedEdgeForUpdateLocked(ctx, edge.ID)
		if err == ErrNotFound {
			if updateRequest.Before != nil {
				return localizedError(localization.StorageTransactionEdgeChanged(string(edge.ID)), ErrConflict)
			}
			return tx.missingWriteTargetLocked(bufferedEdgeEntity, string(edge.ID))
		}
		if errors.Is(err, ErrConflict) {
			return err
		}
		if err != nil {
			return fmt.Errorf("reading edge: %w", err)
		}
		if err := tx.enrollCommittedWriteLocked(edgeKey(edge.ID), "edge"); err != nil {
			return err
		}
		// Only the first mutation compares the caller's observation with the
		// committed predecessor. Later edits may reuse that same observation;
		// their own pending image is not an independently committed peer.
		if updateRequest.Before != nil && !sameStoredEdgeIdentity(updateRequest.Before, oldEdge) {
			return localizedError(localization.StorageTransactionEdgeChanged(string(edge.ID)), ErrConflict)
		}
	}

	// If endpoints changed, verify they exist and update outgoing/incoming indexes.
	if oldEdge.StartNode != edge.StartNode || oldEdge.EndNode != edge.EndNode {
		if _, visible, err := tx.visibleNodeLabelsLocked(ctx, edge.StartNode); err != nil {
			return err
		} else if !visible {
			return localizedError(localization.StorageTransactionStartNodeMissing(string(edge.StartNode)), tx.missingWriteTargetLocked(endpointEntity(edge.StartNode)))
		}
		if _, visible, err := tx.visibleNodeLabelsLocked(ctx, edge.EndNode); err != nil {
			return err
		} else if !visible {
			return localizedError(localization.StorageTransactionEndNodeMissing(string(edge.EndNode)), tx.missingWriteTargetLocked(endpointEntity(edge.EndNode)))
		}

		if oldOutKey := tx.engine.outgoingIndexKeyStringLookup(oldEdge.StartNode, edge.ID); oldOutKey != nil {
			tx.bufferDelete(oldOutKey)
		}
		if oldInKey := tx.engine.incomingIndexKeyStringLookup(oldEdge.EndNode, edge.ID); oldInKey != nil {
			tx.bufferDelete(oldInKey)
		}
		tx.bufferDeleteEdgeBetweenIndexes(oldEdge)
		newOutKey, err := tx.engine.outgoingIndexKeyString(tx.staged(), edge.StartNode, edge.ID)
		if err != nil {
			return fmt.Errorf("outgoing index: %w", err)
		}
		tx.bufferSet(newOutKey, []byte{})
		newInKey, err := tx.engine.incomingIndexKeyString(tx.staged(), edge.EndNode, edge.ID)
		if err != nil {
			return fmt.Errorf("incoming index: %w", err)
		}
		tx.bufferSet(newInKey, []byte{})
		if err := tx.bufferSetEdgeBetweenIndexes(edge); err != nil {
			return fmt.Errorf("edge-between index: %w", err)
		}
	}

	// If type changed, update edge type index.
	if oldEdge.Type != edge.Type {
		if oldEdge.Type != "" {
			if oldTypeKey := tx.engine.edgeTypeIndexKeyStringLookup(oldEdge.Type, edge.ID); oldTypeKey != nil {
				tx.bufferDelete(oldTypeKey)
			}
		}
		if oldEdge.StartNode == edge.StartNode && oldEdge.EndNode == edge.EndNode {
			tx.bufferDeleteEdgeBetweenIndexes(oldEdge)
		}
		if edge.Type != "" {
			newTypeKey, err := tx.engine.edgeTypeIndexKeyString(tx.staged(), edge.Type, edge.ID)
			if err != nil {
				return fmt.Errorf("edge type index: %w", err)
			}
			tx.bufferSet(newTypeKey, []byte{})
		}
		if oldEdge.StartNode == edge.StartNode && oldEdge.EndNode == edge.EndNode {
			if err := tx.bufferSetEdgeBetweenIndexes(edge); err != nil {
				return fmt.Errorf("edge-between index: %w", err)
			}
		}
	}

	header, err := tx.stageEdgeBodyLocked(edge)
	if err != nil {
		return err
	}
	if outKey := tx.engine.outgoingIndexKeyStringLookup(edge.StartNode, edge.ID); outKey != nil {
		tx.bufferSet(outKey, header)
	}
	if inKey := tx.engine.incomingIndexKeyStringLookup(edge.EndNode, edge.ID); inKey != nil {
		tx.bufferSet(inKey, header)
	}

	// Track for read-your-writes.
	edgeCopy := copyEdge(edge)
	tx.setPendingEdgeLocked(edgeCopy)
	tx.bufferEdgeReplacementCountDeltasLocked(oldEdge, edge)

	tx.operations = append(tx.operations, Operation{
		Type:      OpUpdateEdge,
		Timestamp: time.Now(),
		EdgeID:    edge.ID,
		Edge:      edgeCopy,
		OldEdge:   oldEdge,
	})

	return nil
}

// bufferEdgeReplacementCountDeltasLocked owns the typed counter change for an
// UPDATE that changes the stored relationship's type. An unchanged type
// contributes no delta. The update's operation keeps the old and new images,
// from which the commit derives the positional counters.
func (tx *BadgerTransaction) bufferEdgeReplacementCountDeltasLocked(oldEdge, edge *Edge) {
	if oldEdge.Type != edge.Type {
		tx.bufferAdjustEdgeTypeCount(namespaceForEdgeID(edge.ID), oldEdge.Type, -1)
		tx.bufferAdjustEdgeTypeCount(namespaceForEdgeID(edge.ID), edge.Type, 1)
	}
}

// DeleteEdge deletes an edge from the transaction.
func (tx *BadgerTransaction) DeleteEdge(ctx context.Context, edgeID EdgeID) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()

	if err := tx.ensureOperationAllowedLocked(transactionDataWrite); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if edgeID == "" {
		return ErrInvalidID
	}
	if err := tx.pinNamespaceFromIDLocked(string(edgeID)); err != nil {
		return err
	}
	// A relationship this transaction already deleted, itself or with its
	// node, is gone: deleting it again changes nothing (#827).
	if _, deleted := tx.deletedEdges[edgeID]; deleted {
		return ErrNotFound
	}
	if _, hiddenCreate := tx.edgeCreateNoOps[edgeID]; hiddenCreate {
		// CREATE followed by DELETE has no physical effect on its hidden
		// predecessor. Remove only the transaction-visible candidate.
		delete(tx.edgeCreateNoOps, edgeID)
		return nil
	}

	if tx.engine.idDict.hasRelationshipEndpoints(tx.namespace) {
		links, err := tx.incidentEdgesLocked(ctx, physicalEndpointSlot(edgeID), true)
		if err != nil {
			return err
		}
		// A self-reference disappears with this edge. Only other links
		// would survive and become dangling references.
		for _, link := range links {
			if link.ID != edgeID {
				return ErrRelationshipReferenced
			}
		}
	}
	// Get edge to delete its indexes
	var edge *Edge
	if pending, exists := tx.pendingEdges[edgeID]; exists {
		edge = pending
	} else {
		var err error
		edge, err = tx.getCommittedEdgeLocked(ctx, edgeID)
		if err == ErrNotFound {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("reading edge: %w", err)
		}
		if err := tx.enrollCommittedWriteLocked(edgeKey(edgeID), "edge"); err != nil {
			return err
		}
	}

	if _, deferred := tx.deferredEdgeWrites[edgeID]; deferred {
		delete(tx.deferredEdgeWrites, edgeID)
		if tx.cancelledEdgeWrites == nil {
			tx.cancelledEdgeWrites = make(map[EdgeID]struct{})
		}
		tx.cancelledEdgeWrites[edgeID] = struct{}{}
	} else {
		tx.bufferDelete(edgeKey(edgeID))
		if outKey := tx.engine.outgoingIndexKeyStringLookup(edge.StartNode, edgeID); outKey != nil {
			tx.bufferDelete(outKey)
		}
		if inKey := tx.engine.incomingIndexKeyStringLookup(edge.EndNode, edgeID); inKey != nil {
			tx.bufferDelete(inKey)
		}
		if typeKey := tx.engine.edgeTypeIndexKeyStringLookup(edge.Type, edgeID); typeKey != nil {
			tx.bufferDelete(typeKey)
		}
		tx.bufferDeleteEdgeBetweenIndexes(edge)
	}

	// Track deletion
	tx.removePendingEdgeLocked(edgeID)
	tx.deletedEdges[edgeID] = struct{}{}

	// Derived per-type counter follows the index entry removal (issue #638).
	// The commit derives the positional counters from the delete's operation.
	tx.bufferAdjustEdgeTypeCount(namespaceForEdgeID(edgeID), edge.Type, -1)

	tx.operations = append(tx.operations, Operation{
		Type:      OpDeleteEdge,
		Timestamp: time.Now(),
		EdgeID:    edgeID,
		OldEdge:   edge,
	})

	return nil
}

// A long-lived explicit transaction may execute many unrelated projections.
// Keep the snapshot replay optimization bounded so retained decoded rows cannot
// grow with the number of distinct query shapes.
const maxSnapshotProjectedLabelStreams = 8

// Commit applies all changes atomically with full constraint validation.
// Explicit transactions get strict ACID durability with immediate fsync.
// CommitContext is Commit, cancellable by ctx while the transaction is
// validated: if ctx is cancelled (TERMINATE TRANSACTIONS, a disconnected
// client) before the writes are applied, the commit fails with ctx's error
// and nothing is stored. Once the writes are being applied the commit runs to
// completion, so a commit is never partially applied.
func (tx *BadgerTransaction) CommitContext(ctx context.Context) error {
	return tx.PublishCommit(ctx, CommitPublication{})
}

// commitCancelPollEvery is how many nodes commit-time validation checks
// between polls of the commit context.
const commitCancelPollEvery = 256

// Commit is the context-free commit: it has no caller to cancel it, so its
// own lifetime (context.Background) is the boundary commit-time validation
// reads run on. CommitContext carries the caller's context instead.
func (tx *BadgerTransaction) Commit() error {
	return tx.PublishCommit(context.Background(), CommitPublication{})
}

// commitConflictError reports a Badger write conflict found while committing
// in the storage commit-conflict shape (ErrConflict, localized).
func commitConflictError(err error) error {
	cause := fmt.Errorf("%w: concurrent transaction modified data before commit: %w", ErrConflict, err)
	return localizedError(localization.StorageTransactionCommitConflict(err), cause)
}

// Rollback discards all changes.
func (tx *BadgerTransaction) Rollback() error {
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return err
	}
	if tx.Status != TxStatusActive {
		return ErrTransactionClosed
	}

	tx.closeLocked(TxStatusRolledBack, true, nil)
	return nil
}

// SetMetadata sets transaction metadata (same as Transaction).
func (tx *BadgerTransaction) SetMetadata(metadata map[string]interface{}) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return err
	}

	// Validate size
	totalSize := 0
	for k, v := range metadata {
		totalSize += len(k)
		if v != nil {
			totalSize += len(fmt.Sprint(v))
		}
	}

	if totalSize > 2048 {
		return localizedError(localization.StorageTransactionMetadataTooLarge(totalSize, 2048), nil)
	}

	// Merge through the one per-entry ownership owner. Each merged value is
	// owned here, so the retained map is the image CDC encodes later.
	tx.Metadata = ownedEntries(tx.Metadata, metadata)

	return nil
}

// GetMetadata returns transaction metadata copy.
func (tx *BadgerTransaction) GetMetadata() map[string]interface{} {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	// Always an independent, non-nil image: the caller can neither reach nor
	// replace retained metadata state.
	return ownedEntries(nil, tx.Metadata)
}

// OperationCount returns the number of buffered operations.
func (tx *BadgerTransaction) OperationCount() int {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	// A RejectConnected deletion left for the commit to finish counts:
	// the commit deletes the node or fails.
	return tx.operationCountLocked()
}

func (tx *BadgerTransaction) operationCountLocked() int {
	return tx.endedOperations + len(tx.operations) + len(tx.connectedDeletes)
}

// RequiresCommitValidation reports whether a transaction with no physical
// operations still has a staged decision that only the commit owner can make.
// Hidden-edge CREATE candidates are deliberately operation-free until their
// final image is compared, so implicit transactions must not discard them as
// empty before validateSnapshotIsolationConflicts runs. Mutation sources also
// require validation when a computed SET equals the refreshed target image: no
// physical write does not make a stale derived mutation safe to acknowledge.
func (tx *BadgerTransaction) RequiresCommitValidation() bool {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return len(tx.edgeCreateNoOps) > 0 || len(tx.mutationSources.entries) > 0
}

// AcknowledgedBuffered reports whether the commit was acknowledged through
// the write-behind buffer rather than made durable. The executor's implicit
// path reads it after Commit to decide whether durable receipt metadata
// applies; the WAL begin/commit markers still run, only the receipt is
// suppressed on the eventual-consistency ACK.
func (tx *BadgerTransaction) AcknowledgedBuffered() bool {
	return tx.bufferedAck.Load()
}

// uniqueConstraintScanHook lets storage tests assert that indexed UNIQUE
// validation does not regress to the label-scan fallback.
var uniqueConstraintScanHook func()
var uniqueConstraintScanHookMu sync.RWMutex

// commitTailHook lets storage tests interpose between a successful Badger
// commit and the post-commit tail (derived counts, MVCC sequence, ID
// counters, caches, callbacks) that publishes it. It exists to pin the
// Close-versus-commit ordering; production leaves it nil.
var (
	commitTailHook   func()
	commitTailHookMu sync.RWMutex
)

// writeBehindKeyCandidatesLocked returns the newest buffered version of the
// unflushed nodes with label whose property equals value: the nodes an
// index-backed constraint check must compare besides the index, which is
// maintained at flush. nil without write-behind. It reads the buffer's pending
// value index, so the cost is the matching nodes, not the label's unflushed
// rows; a value without an index key falls back to the label's whole overlay.
// Callers compare the full key / interval themselves.

// PrepareMergeKey readies the transaction for a MERGE that looks up the node
// whose key under label's UNIQUE constraint on property is value, so that
// concurrent MERGEs of one key behave as in Neo4j: one creates the node and
// the others match it, without an error or a retry (#961).
//
// It applies to every MERGE of the transaction, before or after it has read
// or written, and to any number of keys (a MERGE per UNWIND row):
//   - when the key's node was committed after the transaction's snapshot,
//     the MERGE can't see it, so it must not create the key again
//     (catchUpToNode): a transaction that hasn't read through its snapshot
//     or written anything moves the snapshot forward to now, so the MERGE
//     sees the node and everything committed with it, and matches; any
//     other fails with ErrConflict, a transient error, and its retry
//     matches the node;
//   - when the key has no node, the transaction locks the key until it ends,
//     so a concurrent MERGE of the key waits for it to finish; a node
//     committed while this one waited is handled as above.
//
// A wait ends with ErrDeadlock, also transient, when it would close a cycle
// of transactions waiting for each other, with ctx's error, or, after the
// server's transaction timeout (EngineOptions.LockWait), with
// ErrLockWaitTimeout.
func (tx *BadgerTransaction) PrepareMergeKey(ctx context.Context, label, property string, value interface{}) error {
	return tx.PrepareMergeNode(ctx, []string{label}, map[string]interface{}{property: value})
}

// ReleaseMergeKeys releases the MERGE key locks the transaction holds
// (PrepareMergeKey). A transaction a statement failed in can no longer
// commit, so its keys protect nothing, and other MERGEs of them must not
// wait until the client rolls it back.
func (tx *BadgerTransaction) ReleaseMergeKeys() {
	drainReleaseCallbacks(&tx.mu, &tx.mergeKeyReleases)
	tx.mu.Lock()
	tx.releaseEntityWriteLocksLocked()
	tx.mu.Unlock()
}

// catchUpToNode readies the transaction for a MERGE that will look up node
// nodeID. When the node was committed after the snapshot, a transaction that
// has observed nothing yet moves its snapshot forward; one that has fails
// with ErrConflict, since its MERGE would miss the node and create the key
// again. by names what the MERGE finds it by: where that was the same at the
// snapshot, it does not miss the node (N152-1076). nil is for a MERGE that writes
// the node, which any commit of it stops.
func (tx *BadgerTransaction) catchUpToNode(ctx context.Context, nodeID NodeID, by func() *MutationReadNames) error {
	head, err := tx.engine.GetNodeCurrentHead(ctx, nodeID)
	if err == ErrNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.Status != TxStatusActive {
		return nil
	}
	newer, err := tx.snapshotHeadConflict(bufferedNodeEntity, string(nodeID), head.Version)
	if err != nil || !newer {
		return err
	}
	if tx.observedLocked() {
		if by != nil {
			moved, err := tx.mutationReadChangedLocked(ctx, mutationSourceKey{kind: bufferedNodeEntity, id: string(nodeID)}, by(), nil)
			if err != nil || !moved {
				return err
			}
		}
		// Wire contract: substrings "conflict:" and "changed after transaction start" are
		// matched by downstream Bolt classifiers as transient.
		// See docs/plans/consumer-pinned-error-contract-plan.md §2.2.
		return localizedError(localization.StorageTransactionNodeChanged(string(nodeID)), ErrConflict)
	}
	return tx.advanceSnapshotLocked(ctx, false)
}

// observedLocked reports whether the transaction has read through its
// snapshot or staged a write, so its snapshot can no longer move. An
// observed reader can still take an individual entity's write lock.
func (tx *BadgerTransaction) observedLocked() bool {
	return tx.observed || tx.hasStagedWritesLocked()
}

// replayedSinceBeginLocked reports whether a write-behind generation may have
// been replayed into Badger since the transaction's Badger snapshot: the
// buffer held one then and has changed since. A replay of a commit the
// transaction already saw through the buffer lands after its snapshot like
// one its own drain applied.
func (tx *BadgerTransaction) replayedSinceBeginLocked() bool {
	w := tx.engine.writeBehind
	return w != nil && tx.bufferEpoch&1 == 1 && w.readEpoch.Load() != tx.bufferEpoch
}

// rebaseBadgerAfterDrainLocked moves a committing transaction onto Badger
// transactions opened after a write-behind drain (orderAfterBufferedCommits)
// or replay (replayedSinceBeginLocked):
// the drained commits landed after its Badger snapshot, so its commit would
// read around them and Badger would report their keys as concurrent writes.
// The MVCC snapshot (readTS) stays its isolation anchor, authoritative under
// write-behind because the flusher backdates its heads to their
// acknowledgement (snapshotHeadConflict); its conflicts are checked again
// against the drained heads, so a commit acknowledged after this
// transaction began still conflicts. Staged ID and property-key counters
// follow the writer transaction.
func (tx *BadgerTransaction) rebaseBadgerAfterDrainLocked(ctx context.Context) error {
	snapshotTx, badgerReadTs, err := tx.badgerDB.beginTxn(false)
	if err != nil {
		return err
	}
	next := tx.badgerDB.newTxnAt(badgerReadTs, true)
	if tx.engine.idDict != nil {
		tx.engine.idDict.moveTxnCounters(tx.badgerTx, next)
	}
	if tx.engine.propKeyDict != nil {
		tx.engine.propKeyDict.moveTxnCounters(tx.badgerTx, next)
	}
	tx.badgerTx.Discard()
	if tx.snapshotTx != nil {
		tx.snapshotTx.Discard()
	}
	if tx.badgerReadHeld {
		tx.badgerDB.endRead(tx.badgerReadTs)
	}
	tx.snapshotTx = snapshotTx
	tx.badgerReadTs = badgerReadTs
	tx.badgerReadHeld = true
	tx.badgerTx = next
	tx.clearSnapshotCachesLocked()
	return tx.validateSnapshotIsolationConflicts(ctx)
}

// ConstraintViolationError is returned when a constraint is violated.
//
// Cause is set when the violation is detected at a non-validation layer
// — currently used by the snapshot-isolation check when a MERGE's
// UpdateNode hits a peer-committed node that already carries the
// matching unique value. Surfacing the underlying ErrConflict via
// Unwrap keeps errors.Is(err, ErrConflict) and the transient classifier
// working so retry-aware drivers still see the transient sentinel even
// though the visible message is the consumer-pinned constraint shape.
type ConstraintViolationError struct {
	Type       ConstraintType
	Label      string
	Properties []string
	Message    string
	Cause      error
}

func (e *ConstraintViolationError) Error() string {
	return fmt.Sprintf("Constraint violation (%s on %s.%v): %s",
		e.Type, e.Label, e.Properties, e.Message)
}

func (e *ConstraintViolationError) Unwrap() error {
	return e.Cause
}

func (tx *BadgerTransaction) releaseMergeAdmissionLocked() {
	for _, release := range tx.mergeKeyReleases {
		release()
	}
	tx.mergeKeyReleases = nil
}

func (tx *BadgerTransaction) hasStagedWritesLocked() bool {
	return len(tx.operations) > 0 || len(tx.pendingWrites) > 0 || len(tx.pendingDeletes) > 0 ||
		len(tx.pendingNodes) > 0 || len(tx.pendingEdges) > 0 || len(tx.deletedNodes) > 0 || len(tx.deletedEdges) > 0
}
