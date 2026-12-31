package storage

// Write-behind integration for BadgerEngine.
//
// When BadgerOptions.WriteBehind is set, implicit (autocommit) transaction
// commits are captured into the engine's rotating commit buffer after every
// commit-time validation succeeds, and acknowledged immediately. A background
// flusher replays drained generations into Badger inside one real Badger
// transaction — the amortization that recovers ingest throughput. Explicit
// transactions and snapshot opens drain the buffer first.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/memory"
)

// bufferedMemoryAdmissionError keeps the shared application-pressure status
// through storage, Cypher, Bolt and HTTP while retaining the limiting cause.
type bufferedMemoryAdmissionError struct{ cause error }

func (e *bufferedMemoryAdmissionError) Error() string { return e.StatusMessage() }
func (e *bufferedMemoryAdmissionError) Unwrap() error { return e.cause }
func (e *bufferedMemoryAdmissionError) BoltErrorCode() string {
	return "Neo.TransientError.General.MemoryPoolOutOfMemoryError"
}
func (e *bufferedMemoryAdmissionError) StatusMessage() string {
	if errors.Is(e.cause, memory.ErrStaleSample) {
		return localization.ApplicationMemoryUnavailable().Fallback
	}
	return localization.ApplicationMemoryPressure().Fallback
}

func bufferedMemoryError(cause error) error {
	message := localization.ApplicationMemoryPressure()
	if cause == memory.ErrStaleSample {
		message = localization.ApplicationMemoryUnavailable()
	}
	return &bufferedMemoryAdmissionError{cause: localization.NewLocalizedError(
		"Neo.TransientError.General.MemoryPoolOutOfMemoryError", message, cause)}
}

// estimateBufferedCommitBytes forecasts payload plus read-overlay growth
// before the replayable WAL boundary. The physical cgroup sample remains the
// final pressure check; this deliberately overestimates shared references.
func estimateBufferedCommitBytes(c *bufferedCommit) int64 {
	return estimateBufferedPayloadBytes(c.namespace, c.txID, c.ops, c.writes, c.deletes, c.idEntries, c.propKeyDrain, len(c.labelDeltas), len(c.edgeTypeDeltas), len(c.edgeTypeLabelDeltas))
}

// estimateBufferedPayloadBytes is estimateBufferedCommitBytes over the parts
// of a buffered commit it reads, so admission can forecast a commit from its
// staged state before the buffered commit exists (NOR-412).
func estimateBufferedPayloadBytes(namespace, txID string, ops []Operation, writes map[string][]byte, deletes map[string]bool, idEntries *txnCounterState, propKeyDrain propKeyTxnDrain, labelDeltas, edgeTypeDeltas, edgeTypeLabelDeltas int) int64 {
	bytes := int64(256 + len(namespace) + len(txID) + 256*len(ops))
	for _, op := range ops {
		bytes += estimateAffectedFactsBytes(op.DeletedEdgeFacts)
		bytes += int64(len(op.NodeID) + len(op.EdgeID) + 16*len(op.DeletedEdgeIDs))
		for _, node := range [2]*Node{op.Node, op.OldNode} {
			bytes += estimateRetainedNodeBytes(node, nil)
		}
		for _, edge := range [2]*Edge{op.Edge, op.OldEdge} {
			bytes += estimateRetainedEdgeBytes(edge)
		}
	}
	for key, value := range writes {
		bytes += int64(64 + len(key) + len(value))
	}
	for key := range deletes {
		bytes += int64(48 + len(key))
	}
	if idEntries != nil {
		bytes += 64 + int64(16*(len(idEntries.nodes)+len(idEntries.edges)))
		for _, id := range idEntries.nodes {
			bytes += int64(len(id))
		}
		for _, id := range idEntries.edges {
			bytes += int64(len(id))
		}
	}
	for namespace := range propKeyDrain.counters {
		bytes += int64(32 + len(namespace))
	}
	for _, entry := range propKeyDrain.pending {
		bytes += int64(48 + len(entry.namespace) + len(entry.name))
	}
	bytes += int64(64*labelDeltas + 64*edgeTypeDeltas + 80*edgeTypeLabelDeltas)
	return bytes
}

// SetBufferedCommitWAL installs the WAL that receives the durable payload of
// every acknowledged write-behind commit. It is called once, at construction,
// by NewWALEngine before the engine serves traffic.
func (b *BadgerEngine) SetBufferedCommitWAL(w *WAL) {
	_, err := b.beginHelperTxn()
	if err != nil {
		return
	}
	defer b.work.Leave()
	if b.writeBehind != nil {
		w.bindPropertyDictionary(b.propKeyDict)
	}
	b.bufferedCommitWAL = w
}

// commitBufferedLocked captures the transaction's validated, materialized
// commit state into the engine's write-behind buffer and closes the
// transaction as committed without writing to Badger. The caller has already
// run every validation phase (constraints, snapshot isolation, connected
// deletes) and holds the engine write barrier.
//
// admitted reports that admission chose the route (bufferedForecastFitsLocked,
// NOR-412); journaled that the commit's semantic record is already in the
// journal. For such a commit a buffered record over the buffer's limit is
// left out instead of refusing the commit: the journal holds the commit's
// semantic record, which the recovery at open applies. The buffered record's
// append flushes the journal out of the process (AppendBufferedCommit); a
// commit that leaves the record out calls the journal's flush itself
// (flushAppended).
//
// preparedContinuation is a prepared commit's handoff to the owner that
// journals and accepts it (PublishCommit's private preparation callback). It
// runs after this commit's memory reservation and before the journal holds any
// record of the commit, and returns the detached completion context the
// accepted command owns; an ordinary commit passes nil. publication receives
// the commit's hold of the notification order as soon as it is taken, so the
// caller's existing defer releases it however this commit is left, after this
// transaction's mutex and write locks.
func (tx *BadgerTransaction) commitBufferedLocked(preparationContext context.Context, admitted, journaled bool, preparedContinuation func(context.Context) (context.Context, error), publication **commitNotification, shareEndpointLabels bool) error {
	// Publication position: an ordinary commit reserves it first, before the
	// accounting callback that may replay the buffer and before any stripe. A
	// prepared commit reserves it only once its handoff accepts, so an
	// unaccepted preparation never parks the publication queue.
	if preparedContinuation == nil {
		*publication = tx.engine.holdPublication()
	}
	// The commit is acknowledged under its entities' write-order stripes, so
	// a write of the same entities that commits to Badger itself
	// (orderAfterBufferedCommits) falls wholly before or after it. They are
	// taken first, as such a write takes them before any commit lock.
	// A node it deletes is held exclusively, so no commit writing a
	// relationship of that node is acknowledged alongside it.
	var stripes, deletions orderStripeSet
	entities, err := operationEntities(preparationContext, tx.operations)
	if err != nil {
		return tx.abortCommitLocked(err)
	}
	stripes.entities(entities)
	for _, id := range entities.deletedNodes {
		deletions.add(string(id))
	}
	if err := tx.engine.writeBehind.order.lockMixedContext(preparationContext, &stripes, &deletions); err != nil {
		return tx.abortCommitLocked(err)
	}
	// held is the exact stripe state: a parked preparation releases it and the
	// accepted completion lifetime reacquires the same computed sets.
	held := true
	defer func() {
		if held {
			tx.engine.writeBehind.order.unlockMixed(&stripes, &deletions)
		}
	}()
	// Both prepared and ordinary buffered commits validate while these
	// stripes are held and before either journal can hold the commit.
	var labels map[NodeID]positionalStoredLabels
	if shareEndpointLabels {
		labels = make(map[NodeID]positionalStoredLabels)
	}
	if err := tx.revalidateEndpointsLocked(preparationContext, labels); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return err
	}
	if shareEndpointLabels {
		if _, err := tx.derivePositionalCountDeltasLocked(preparationContext, labels); err != nil {
			return tx.abortCommitLocked(err)
		}
	}
	physicalOps := tx.physicalOperationsLocked()
	if len(physicalOps) == 0 && len(tx.pendingWrites) == 0 && len(tx.pendingDeletes) == 0 {
		tx.releaseSnapshotReaderLocked()
		tx.closeLocked(TxStatusCommitted, true, nil)
		return nil
	}
	if tx.namespace == "" {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return localizedError(localization.StorageTransactionCommitNamespaceMissing(), nil)
	}

	// Ownership transfer, not copies: this is an implicit autocommit, the
	// transaction ends right after the ACK and lets go of the staged maps and
	// operations, so nothing else can touch these again. Until the buffer takes
	// it, the commit belongs to the transaction, whose end gives back what it
	// holds.
	c := &bufferedCommit{
		logicalTxID: tx.commitLogicalID,
		namespace:   tx.namespace,
		txID:        tx.ID,
		ops:         physicalOps,
		writes:      tx.pendingWrites,
		deletes:     tx.pendingDeletes,
	}
	tx.handover = c
	// Allocate the commit's MVCC version NOW, at ACK time: the DB-local
	// sequence counter pins the commit's place in history, so the flusher
	// materializes heads that are already ordered against every later
	// transaction's snapshot — no backdating or flush-time ordering games.
	// The version is published at the acknowledgement below, or abandoned by
	// the transaction's end if the commit fails before it.
	if version, err := tx.reserveCommitVersionLocked(preparationContext); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return err
	} else {
		c.version = version
	}
	c.counterNodeMax, c.counterEdgeMax = tx.engine.idDict.flushTxnCounters(tx.badgerTx)
	c.idEntries = tx.engine.idDict.takeTxnCommitting(tx.badgerTx)
	c.hasCounters = true
	c.propKeyDrain = tx.engine.propKeyDict.flushTxnCounters(tx.badgerTx)
	// Capture the derived-count deltas the sync path applies after commit;
	// replay merges and applies them under the count locks. Ownership
	// transfer, not copies: the transaction's end lets go of these exact maps,
	// so it can never mutate them after the ACK, and the replay only reads them.
	c.labelDeltas = tx.pendingLabelCountDeltas
	c.edgeTypeDeltas = tx.pendingEdgeTypeCountDeltas
	c.edgeTypeLabelDeltas = tx.pendingEdgeTypeLabelCountDeltas

	logicalID := tx.ID
	if tx.commitLogicalID != "" {
		logicalID = tx.commitLogicalID
	}
	// The stored-entity accounting this commit announces. A raw commit
	// announces it here, before its route decisions; a prepared commit
	// announces the accepted image after its handoff, where
	// captureStoredEntityChanges reuses that image instead of reading the
	// touched entities again.
	var accounting func()
	captureAccounting := func(accountingContext context.Context) error {
		registry := tx.engine.storedEntityObservers.Load()
		if registry == nil {
			return nil
		}
		entry := (*registry)[tx.namespace]
		if entry.observer == nil {
			return nil
		}
		changes, err := tx.engine.captureStoredEntityChanges(accountingContext, storedEntityCapture{staged: tx, countsOnly: entry.countsOnly})
		if err != nil {
			return err
		}
		accounting, err = entry.observer(StoredEntityPublication{Namespace: tx.namespace, LogicalID: logicalID, Changes: changes})
		if err != nil {
			return err
		}
		return accountingContext.Err()
	}
	if preparedContinuation == nil {
		if err := captureAccounting(preparationContext); err != nil {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return err
		}
	}

	forecast := estimateBufferedCommitBytes(c)
	omitRecord := admitted && journaled && forecast > maxBufferedWALPayloadBytes
	if forecast > maxBufferedWALPayloadBytes && !omitRecord {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return fmt.Errorf("wal: buffered commit exceeds decoded payload limit: %w", badger.ErrTxnTooBig)
	}
	if policy := tx.engine.memoryPolicy; policy != nil {
		lease, err := policy.Reserve(forecast)
		if err != nil {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return bufferedMemoryError(err)
		}
		c.memoryLease = lease
	}
	// The reservation precedes the prepared handoff: a commit the policy
	// refuses is refused before the journal owner holds any record of it, and
	// the acknowledged generation retains this same lease.
	completionContext := preparationContext
	if preparedContinuation != nil {
		// A parked preparation must not hold this commit's mixed stripes: its
		// journal acceptance and quorum wait run without them, and the same
		// computed sets are reacquired under the accepted completion lifetime.
		tx.engine.writeBehind.order.unlockMixed(&stripes, &deletions)
		held = false
		accepted, err := preparedContinuation(preparationContext)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		// The handoff accepted this commit: reserve its place in the
		// notification order before buffer publication and accounting callbacks.
		*publication = tx.engine.holdPublication()
		completionContext = accepted
		if err := tx.engine.writeBehind.order.lockMixedContext(completionContext, &stripes, &deletions); err != nil {
			return tx.abortCommitLocked(err)
		}
		held = true
		// The accepted prepared image is this commit's stored-entity
		// accounting; captureStoredEntityChanges reuses it.
		if err := captureAccounting(completionContext); err != nil {
			return tx.abortCommitLocked(err)
		}
	}
	// The prepared handoff may have appended a complete semantic record to
	// this WAL. Its flush still gates the ACK when the physical record is omitted.
	if prepared := tx.preparedEntityCommit; admitted && journaled && prepared != nil &&
		prepared.journaledWAL.Load() == tx.engine.bufferedCommitWAL {
		omitRecord = true
	}
	indexBefore, releaseIndexProjection, err := tx.prepareCascadeIndexProjection(completionContext, c.ops, false)
	if err != nil {
		return tx.abortCommitLocked(err)
	}
	defer releaseIndexProjection()
	// Durability boundary: write the commit's full payload to the WAL and
	// push it to the kernel page cache BEFORE acknowledging. If the process
	// is killed before the background flusher lands the generation, the WAL
	// still holds every acknowledged write and RecoverBufferedCommits
	// replays it at the next open. write(2), not fsync: this closes the
	// kill -9 loss window without reintroducing the per-commit fsync the
	// buffer exists to avoid; power-loss durability remains the durable
	// synchronous path's contract.
	if err := DecidePublication(completionContext, func() error {
		if tx.engine.bufferedCommitWAL != nil {
			recorded := false
			if !omitRecord {
				c.walIDs = tx.engine.idDict
				err := tx.engine.bufferedCommitWAL.AppendBufferedCommit(c, tx.engine.propKeyDict)
				c.walIDs = nil
				if err != nil && !(admitted && journaled && errors.Is(err, errBufferedPayloadTooLarge)) {
					return err
				}
				recorded = err == nil
			}
			// The commit's semantic record is the only record of it in the
			// journal. It is flushed out of this process here, before the
			// acknowledgement, as the buffered record's forced flush does for a
			// commit that has one. A failed flush is returned as a failed append is.
			if !recorded {
				if err := tx.engine.bufferedCommitWAL.flushAppended(); err != nil {
					return err
				}
			}
		}

		tx.releaseSnapshotReaderLocked()
		states := tx.engine.writeBehind.AppendCommit(*c)
		states.cascadeIndexBefore = indexBefore
		tx.handover, tx.buffered = nil, true
		// Acknowledged: the commit's version is published to every later cut.
		tx.retireCommitVersionLocked()
		// The pending value overlay is the authority until the physical
		// equality postings move with the generation that flushes it.
		// Acknowledged relationships are visible to every later read through the
		// buffer overlay, so retained relationship equality indexes must see the
		// same frame at acknowledgement, not only when the generation flushes.
		tx.engine.publishRelationshipIndexMembership(states)
		// The write is committed and visible to every later read the moment it is
		// buffered, so the query-result cache's revision token must advance NOW,
		// not at flush. The sync path advances it per-op through the notify*
		// callbacks in its commit tail; the buffered path defers those callbacks
		// to the flusher, so without this a cached read that shares no label with
		// the write (e.g. a whole-type relationship count) stays stale until the
		// generation flushes (PR #1043 retest @39f0f03f, issue A).
		//
		// The accounting's callback runs before it and is foreign code: if it
		// panics, readers still learn of the commit, and the panic surfaces.
		defer func() {
			tx.engine.graphMutationVersions.changed(tx.namespace)
			tx.bufferedAck.Store(true)
		}()
		if accounting != nil {
			accounting()
		}
		return nil
	}); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return err
	}
	tx.closeLocked(TxStatusCommitted, true, nil)
	return nil
}

// persistReplayTxnCounters makes one generation's property-key tokens
// durable through the generation's commit writer: through the large commit
// once it has turned large (the flusher holds the commit gate exclusively
// and must not re-enter it), and through ordinary commits otherwise,
// mirroring the sync commit path's finish.
func (b *BadgerEngine) persistReplayTxnCounters(cw *commitWriter, drain propKeyTxnDrain) error {
	var to batchTarget = b.db
	if cw.large != nil {
		to = cw.large
	}
	return b.propKeyDict.persistTxnCounters(cw.ctx, to, drain)
}

// replayWriteBehind replays one drained generation into Badger. It marks
// the generation applied on success so the buffer retires it.
func (b *BadgerEngine) replayWriteBehind(buf *CommitBuffer) error {
	commits := buf.Commits()
	if len(commits) == 0 {
		return nil
	}
	return b.applyBufferedCommitsWithCountPublication(commits, func() { buf.countsApplied.Store(true) }, func() {
		buf.markApplied()
		// A claimed drain owns settlement after dispatch. Remove its overlay
		// before a listener can Flush and wait on that same claim. Unclaimed
		// replay keeps the existing replay/retirement separation: a later
		// drain can retire and settle it itself.
		if buf.draining.Load() {
			b.writeBehind.removeDrained(buf)
		}
	})
}

// applyBufferedCommits replays buffered commits into Badger: a single Badger
// transaction applies every buffered statement's physical operations and raw
// KV writes, then the commit tail runs (MVCC sequence persistence, ID
// counters, derived counts, caches, callbacks). Before the transaction
// commits it also writes each commit's flush marker key, so the marker is
// durable exactly when the data is — recovery at open skips any commit whose
// marker exists.
func (b *BadgerEngine) applyBufferedCommits(commits []bufferedCommit) error {
	defer b.drainCommitNotifications()
	return b.applyBufferedCommitsWithCountPublication(commits, nil)
}

// publishCounts retires the generation count overlay under the same locks that
// publish persisted counters. beforeNotifications runs on success after the
// count locks are released and before listener notifications become ready.
func (b *BadgerEngine) applyBufferedCommitsWithCountPublication(commits []bufferedCommit, publishCounts func(), beforeNotifications ...func()) error {
	if len(commits) == 0 {
		return nil
	}

	txn, readTs, err := b.db.beginTxn(true)
	if err != nil {
		return err
	}
	defer b.db.endRead(readTs)
	// Acknowledged replay owns detached completion, independent of both the
	// original caller and engine-stop cancellation. Select it once for the
	// writer, token persistence and required post-durable count tail.
	accepted := context.Background()
	cw := b.newCommitWriter(accepted, b.db, txn)
	// A recovered commit without a version reserves one in this writer; it
	// is published with the replay, or abandoned with it.
	defer b.mvccReservations.publishTxn(txn)
	recovered := false
	for _, commit := range commits {
		if commit.recovered {
			recovered = true
			break
		}
	}
	if !recovered {
		cw.configureStoredEntityPublication("", true)
	}
	notification := b.queueCommitOperations(nil, nil, notificationAtCommit)
	cw.notification = notification
	defer func() { b.readyCommitNotification(notification) }()

	// Write through the commit writer's own batch writer, exactly like the
	// sync commit path: cw.finish() commits cw.batchWriter's open batch, so
	// a separate batchWriter whose txn never follows the batch rotation
	// would make finish write the intent delete through an already-committed
	// (discarded) transaction.
	w := &cw.batchWriter

	originalHoldLabel, originalHoldEdge := false, false
	for _, commit := range commits {
		originalHoldLabel = originalHoldLabel || len(commit.labelDeltas) > 0
		originalHoldEdge = originalHoldEdge || len(commit.edgeTypeDeltas) > 0 || len(commit.edgeTypeLabelDeltas) > 0
	}
	commits, err = unappliedBufferedCommits(accepted, txn, commits)
	if err != nil {
		cw.discard()
		return err
	}

	var maxNode, maxEdge uint64
	anyCounters := false
	labelDeltas := make(map[namespaceLabel]int64)
	edgeTypeDeltas := make(map[namespaceEdgeType]int64)
	edgeTypeLabelDeltas := make(map[edgeTypeLabelDelta]int64)

	// Count locks precede the commit gate even when assembly turns large.
	for _, c := range commits {
		for k, d := range c.labelDeltas {
			labelDeltas[k] += d
		}
		for k, d := range c.edgeTypeDeltas {
			edgeTypeDeltas[k] += d
		}
		for k, d := range c.edgeTypeLabelDeltas {
			edgeTypeLabelDeltas[k] += d
		}
	}
	holdLabel := len(labelDeltas) > 0 || originalHoldLabel
	holdEdge := len(edgeTypeDeltas) > 0 || len(edgeTypeLabelDeltas) > 0 || originalHoldEdge
	countsHeld := false
	acquireCounts := func() {
		if countsHeld {
			return
		}
		if holdLabel {
			b.labelCountWriteMu.Lock()
		}
		if holdEdge {
			b.edgeTypeCountWriteMu.Lock()
		}
		b.totalCountWriteMu.Lock()
		countsHeld = true
	}
	cw.beforeLarge = func(context.Context) error { acquireCounts(); return nil }
	defer func() {
		if countsHeld {
			b.totalCountWriteMu.Unlock()
			if holdEdge {
				b.edgeTypeCountWriteMu.Unlock()
			}
			if holdLabel {
				b.labelCountWriteMu.Unlock()
			}
		}
	}()
	abort := func(err error) error {
		// Mirror the sync commit's abort: if the generation's writes turned
		// the commit large, beginLargeCommit holds the commit gate
		// exclusively and lc.abort rolls the batches back and releases it.
		// Leaking the gate here would park every later commit (shared and
		// exclusive) forever. The open batch belongs to the writer and is
		// discarded without committing.
		// Entries the replay resolved stay pending (discardTxnCounters).
		b.idDict.discardTxnCounters(cw.txn)
		if abortErr := cw.abort(); abortErr != nil {
			err = fmt.Errorf("%w (rolling back: %v)", err, abortErr)
		}
		cw.discard()
		return err
	}

	if len(commits) == 0 {
		cw.discard()
		acquireCounts()
		if publishCounts != nil {
			publishCounts()
		}
		b.totalCountWriteMu.Unlock()
		if holdEdge {
			b.edgeTypeCountWriteMu.Unlock()
		}
		if holdLabel {
			b.labelCountWriteMu.Unlock()
		}
		countsHeld = false
		for _, before := range beforeNotifications {
			before()
		}
		return nil
	}

	// Capture constraint metadata before any write can promote the physical
	// writer to the exclusive commit gate. Recovered operation images are
	// hydrated below; their late key derivation reads only these snapshots.
	schemas := make(map[string]*SchemaManager, 1)
	constraints := make(map[string]*publicationConstraintView, 1)
	for _, c := range commits {
		if _, exists := schemas[c.namespace]; exists {
			continue
		}
		if c.namespace == "" {
			schemas[c.namespace] = nil // historical frames still publish membership
			continue
		}
		schema := b.GetSchemaForNamespace(c.namespace)
		schemas[c.namespace] = schema
		view, err := capturePublicationConstraintView(accepted, schema)
		if err != nil {
			return abort(err)
		}
		constraints[c.namespace] = &view
	}

	// Reserve legacy replay versions before the writer can take the exclusive
	// commit gate. A block refill itself uses the exclusive commit gate.
	for _, commit := range commits {
		if commit.recovered && commit.namespace != "" && !commit.version.IsZero() {
			if err := b.prepareRecoveredMVCCVersion(accepted, commit.namespace, commit.version); err != nil {
				return abort(err)
			}
		}
	}
	var legacyVersions map[int]MVCCVersion
	for i, commit := range commits {
		if !commit.version.IsZero() {
			continue
		}
		version, err := b.allocateMVCCVersion(accepted, txn, commit.namespace, time.Now())
		if err != nil {
			return abort(err)
		}
		if legacyVersions == nil {
			legacyVersions = make(map[int]MVCCVersion)
		}
		legacyVersions[i] = version
	}
	for commitIndex := range commits {
		c := &commits[commitIndex]
		if c.hasCounters && !c.recovered {
			anyCounters = true
			if c.counterNodeMax > maxNode {
				maxNode = c.counterNodeMax
			}
			if c.counterEdgeMax > maxEdge {
				maxEdge = c.counterEdgeMax
			}
		}
		// Property-key tokens persist out-of-transaction, exactly as the
		// normal commit path does (they never enter the user txn). When
		// the generation has turned into a large commit the flusher holds
		// the commit gate exclusively, so the token batches must ride the
		// large commit: a db-targeted writer would re-enter the gate's
		// RLock and deadlock against this goroutine's own Lock.
		if err := b.persistReplayTxnCounters(cw, c.propKeyDrain); err != nil {
			return abort(err)
		}
		writes, deletes := c.writes, c.deletes
		if c.recovered {
			var err error
			writes, deletes, err = b.rebindBufferedNumericIDs(cw.txn, c)
			if err != nil {
				return abort(err)
			}
			if err := b.restoreBufferedOperationBodies(cw.txn, c, writes, deletes); err != nil {
				return abort(err)
			}
			if err := validateReboundWALWrites(writes, deletes); err != nil {
				return abort(err)
			}
		}
		// The commit's frame is prepared once, after any recovery hydration
		// has rewritten its operations, and both consumers of this frame read
		// it: the materialization below and the generation's publication.
		frame, err := prepareCommitFrame(accepted, c.ops)
		if err != nil {
			return abort(err)
		}
		version := c.version
		if version.IsZero() {
			version = legacyVersions[commitIndex]
		}
		materialization := mvccCommitMaterialization{writer: w, version: version, frame: frame, staged: true}
		if err := b.materializeMVCCCommit(accepted, materialization); err != nil {
			return abort(err)
		}
		for keyStr := range deletes {
			key := []byte(keyStr)
			cw.rawCache.add(b, key, c.writes[keyStr])
			if err := w.write(accepted, func(t *badger.Txn) error { return t.Delete(key) }); err != nil {
				return abort(err)
			}
		}
		for keyStr, value := range writes {
			if deletes[keyStr] {
				continue
			}
			addPhysicalCacheKey(&cw.rawCache, b, keyStr, c.writes[keyStr])
			if err := w.writeStagedPut(accepted, b, keyStr, value); err != nil {
				return abort(err)
			}
		}
		// Flush marker rides the same transaction as the data: its presence
		// in Badger means the commit's writes are committed, so recovery
		// replay can treat marker-present as already-applied.
		if c.txID != "" {
			markerKey := bufferedCommitMarkerKey(c.namespace, c.txID, c.logicalTxID)
			if err := w.write(accepted, func(t *badger.Txn) error { return t.Set(markerKey, nil) }); err != nil {
				return abort(err)
			}
		}
	}

	acquireCounts()

	if notification != nil {
		total := 0
		for _, c := range commits {
			total += len(c.ops)
		}
		// AddCommit owns the live images. Let delivery detach the shape a
		// listener actually requests, as in synchronous transaction commits.
		notification.privateImages = !recovered
		notification.ops = make([]committedEvent, 0, total)
	}
	for _, c := range commits {
		var err error
		cw.publishKeys, err = appendOperationPublicationKeys(accepted, cw.publishKeys, constraints[c.namespace], c.ops)
		if err != nil {
			return abort(err)
		}
		if notification != nil {
			notification.ops = appendPublicationOperations(notification.ops, c.ops, notification.privateImages)
		}
	}
	cw.publish = func(images *commitCacheImages) {
		// All frames land at one physical boundary. Publish its endpoints,
		// never historical intermediate operations or acknowledged frames.
		for namespace := range schemas {
			var frames, recoveryFrames [][]Operation
			for _, c := range commits {
				if c.namespace == namespace {
					frames = append(frames, c.ops)
					if c.recovered {
						recoveryFrames = append(recoveryFrames, c.ops)
					}
				}
			}
			// The generation is durable: its frames are selected on that
			// accepted completion lifetime, so the fold cannot cancel.
			states, _ := newCommitStates(accepted, frames...)
			if len(recoveryFrames) > 0 {
				claims := states
				if len(recoveryFrames) != len(frames) {
					// Normal frames already published relationship membership at ACK.
					claims, _ = newCommitStates(accepted, recoveryFrames...)
				}
				// Normal buffered frames published relationship membership at
				// acknowledgement. Replaying an older generation after a newer
				// acknowledgement must not replace the newer posting.
				b.publishRelationshipIndexMembership(claims)
			}
			b.publishNodeIndexMembership(states)
			images.acceptStates(states)
		}
		for _, c := range commits {
			b.publishCommitEffects(c.ops, false, c.recovered)
		}
	}

	// The replay resolves IDs too: entries it found pending are persisted
	// by its commit, as the sync path's (markTxnCommitted).
	replayNodeMax, replayEdgeMax := b.idDict.flushTxnCounters(cw.txn)
	if replayNodeMax > maxNode {
		maxNode, anyCounters = replayNodeMax, true
	}
	if replayEdgeMax > maxEdge {
		maxEdge, anyCounters = replayEdgeMax, true
	}
	committing := cw.txn
	if err := cw.finish(); err != nil {
		b.totalCountWriteMu.Unlock()
		b.idDict.discardTxnCounters(committing)
		if holdEdge {
			b.edgeTypeCountWriteMu.Unlock()
		}
		if holdLabel {
			b.labelCountWriteMu.Unlock()
		}
		countsHeld = false
		return abort(err)
	}
	b.idDict.markTxnCommitted(committing)
	for _, c := range commits {
		b.idDict.clearPending(c.idEntries)
	}

	// Commit tail: durability bookkeeping, derived counts, caches, callbacks.
	if anyCounters {
		b.idDict.persistCounters(b.db, maxNode, maxEdge)
	}
	// Apply the generation's merged count deltas in ONE metadata transaction
	// instead of three separate Badger commits while holding the count
	// locks: readers contend with a much shorter locked window. A metadata
	// failure must not surface as a failed user commit, so repair by
	// rebuilding the authoritative counts — the sync path's recovery
	// boundary. The combined transaction is atomic: on failure nothing was
	// applied, so the per-tier retry below stays safe.
	//
	// The generation was accepted before this tail (cw above carries its
	// explicitly detached completion context): its count writes and any
	// repair run on that same unbounded accepted lifetime, never on a
	// caller's request or the engine stop signal.
	if err := b.applyWriteBehindCountDeltasLocked(accepted, labelDeltas, edgeTypeDeltas, edgeTypeLabelDeltas); err != nil {
		if holdLabel {
			if tierErr := b.applyLabelCountDeltasLocked(accepted, labelDeltas); tierErr != nil {
				if repairErr := b.rebuildAuthoritativeLabelCountsLocked(accepted); repairErr != nil && b.log != nil {
					b.log.Error("write-behind replay: label count delta apply and repair failed",
						"subsystem", "storage", "update_error", tierErr, "repair_error", repairErr)
				} else if b.log != nil {
					b.log.Warn("write-behind replay: repaired label counts after delta apply failed",
						"subsystem", "storage", "error", tierErr)
				}
			}
		}
		if holdEdge {
			if tierErr := b.applyEdgeTypeCountDeltasLocked(accepted, edgeTypeDeltas); tierErr != nil {
				if repairErr := b.rebuildAuthoritativeEdgeTypeCountsLocked(accepted); repairErr != nil && b.log != nil {
					b.log.Error("write-behind replay: edge-type count delta apply and repair failed",
						"subsystem", "storage", "update_error", tierErr, "repair_error", repairErr)
				} else if b.log != nil {
					b.log.Warn("write-behind replay: repaired edge-type counts after delta apply failed",
						"subsystem", "storage", "error", tierErr)
				}
			}
			if tierErr := b.applyEdgeTypeLabelCountDeltasLocked(accepted, edgeTypeLabelDeltas); tierErr != nil {
				if repairErr := b.rebuildAuthoritativeEdgeTypeCountsLocked(accepted); repairErr != nil && b.log != nil {
					b.log.Error("write-behind replay: (label, type) count delta apply and repair failed",
						"subsystem", "storage", "update_error", tierErr, "repair_error", repairErr)
				} else if b.log != nil {
					b.log.Warn("write-behind replay: repaired (label, type) counts after delta apply failed",
						"subsystem", "storage", "error", tierErr)
				}
			}
		}
	}
	b.publishBufferedTotalCounts(commits)
	if publishCounts != nil {
		publishCounts()
	}
	b.totalCountWriteMu.Unlock()
	// Close the double-count window before releasing the count locks: the
	// derived-count fast paths hold these same locks, so they observe
	// either the persisted deltas AND the applied flag, or neither —
	// never the persisted deltas while the buffer still sums them.
	if holdEdge {
		b.edgeTypeCountWriteMu.Unlock()
	}
	if holdLabel {
		b.labelCountWriteMu.Unlock()
	}

	countsHeld = false
	for _, before := range beforeNotifications {
		before()
	}
	return nil
}

// publishCommitOperations publishes only derived memory state. The commit
// writer orders it by entity and UNIQUE value; listeners run after retirement.
// Cache/count/revision publication retains its existing timing.
// frame is the caller's prepared commit frame: its states serve the
// index membership and the cache images, and its operations the counts and
// notifications, so publication reads one fold of those operations instead of
// folding them again.
func (b *BadgerEngine) publishCommitOperations(frame commitFrame, publishCounts bool, publishRevision bool, images *commitCacheImages) {
	frame.states.version = images.version
	b.publishIndexMembership(frame.states)
	images.acceptStates(frame.states)
	b.publishCommitEffects(frame.ops, publishCounts, publishRevision)
}

// publishCommitEffects retains operation multiplicity for cardinality,
// observation and notifications. It never edits entity index membership.
func (b *BadgerEngine) publishCommitEffects(ops []Operation, publishCounts, publishRevision bool) {
	for _, op := range ops {
		if publishCounts {
			visitOperationTotalCounts(op, b.publishTotalCountChange)
		}
		observeCommitCacheOperation(op)
	}
	b.prepareCommitOperations(ops, publishRevision)
}

func (b *BadgerEngine) applyWriteBehindCountDeltasLocked(ctx context.Context, label map[namespaceLabel]int64, edgeType map[namespaceEdgeType]int64, edgeTypeLabel map[edgeTypeLabelDelta]int64) error {
	if len(label) == 0 && len(edgeType) == 0 && len(edgeTypeLabel) == 0 {
		return nil
	}
	return b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		for key, delta := range label {
			if err := b.adjustLabelCountInTxn(txn, key.namespace, key.label, delta); err != nil {
				return err
			}
		}
		for key, delta := range edgeType {
			if err := b.adjustEdgeTypeCountInTxn(txn, key.namespace, key.edgeType, delta); err != nil {
				return err
			}
		}
		for key, delta := range edgeTypeLabel {
			if err := b.adjustEdgeTypeLabelCountInTxn(txn, txn, key.sub, key.namespace, key.label, key.edgeType, delta); err != nil {
				return err
			}
		}
		return nil
	})
}

// FlushWriteBehind drains every buffered generation synchronously. It is a
// no-op when write-behind is disabled. It holds the write barrier shared
// while it drains, so Close does not release Badger under it (Close's own
// final drain is admitted), and delivers the drained commits' notifications
// once it released it, so no listener runs while a barrier waiter waits for
// it.
// Cancellation ends this wait; independently accepted replay retains its
// terminal and settlement ownership. Callers supply a non-nil context;
// context.Background selects a non-cancellable flush. Accepted replay retains
// its separate completion lifetime.
func (b *BadgerEngine) FlushWriteBehind(ctx context.Context) error {
	if b.writeBehind == nil {
		return nil
	}
	if err := b.writeBarrier.RLockContext(ctx); err != nil {
		return err
	}
	b.mu.RLock()
	closed := b.ensureOpenLocked(false) != nil
	b.mu.RUnlock()
	if closed {
		b.writeBarrier.RUnlock()
		if b.writeBehind.PendingOps() > 0 {
			return ErrStorageClosed
		}
		return nil
	}
	gens, rotationErr := b.writeBehind.rotate(ctx, true)
	// Every commit acknowledged before the flush is captured; the barrier
	// goes before they are applied. The background worker applies a
	// generation it claimed holding no barrier and then delivers its
	// notifications: a flush waiting for it under the barrier would hold it
	// across that generation's listeners.
	b.writeBarrier.RUnlock()
	if rotationErr != nil {
		return rotationErr
	}
	// Rotation handed acknowledged work to the existing replay owner. Wake it
	// even if cancellation prevents this caller from entering its wait.
	b.writeBehind.signalDrain()
	err := b.writeBehind.flushContext(ctx, false, false)
	if ctxErr := ctx.Err(); ctxErr != nil {
		// Retain any real apply failure already returned.
		if err != nil {
			return err
		}
		return ctxErr
	}
	b.drainCommitNotifications()
	if err != nil {
		return err
	}
	// A generation the background worker claimed is applied when flush
	// returns, but the worker may still be delivering its notifications:
	// wait for them, holding no lock, so every listener of a write
	// acknowledged before the flush has run when it returns. A listener
	// that flushes cannot wait on its own generation: it left the queue
	// before its notifications were delivered.
	for _, g := range gens {
		if ctx.Done() == nil {
			// A request that cannot cancel waits on the generation alone: no
			// timer and no allocation per wait.
			<-g.Settled()
			continue
		}
		select {
		case <-g.Settled():
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// writeBehindEnabled reports whether the buffer is active.
func (b *BadgerEngine) writeBehindEnabled() bool {
	return b.writeBehind != nil
}
