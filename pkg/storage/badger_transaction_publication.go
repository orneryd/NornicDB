package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// CommitPublication specifies the single post-publication callback. The private
// preparation continuation belongs solely to accepted entity-commit admission.
type CommitPublication struct {
	AfterPublication func()
	prepare          func(context.Context) error
}

// PublishCommit commits atomically, then invokes AfterPublication once on
// success after publication locks are released and before synchronous listeners.
// A commit that returns an error or is left by a panic never invokes it, not even
// one that stands because it was written before (publishedLocked). Buffered
// commits use their acknowledged publication boundary. The callback should not
// panic; if it does, the commit stands and the listeners are told of it.
func (tx *BadgerTransaction) PublishCommit(ctx context.Context, request CommitPublication) (commitErr error) {
	operation := transactionRead
	if request.prepare != nil {
		operation = transactionCoordinatorCommit
	}
	if err := tx.clientOwnershipError(operation); err != nil {
		return err
	}
	afterPublication, prepare := request.AfterPublication, request.prepare
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	// The deferred releases of this call hold what they release as values; the
	// transaction's own parts are given back by its end alone (closeLocked).
	engine := tx.engine
	var knowledgePolicyChanged func()
	var notification, publication *commitNotification
	succeeded := false
	defer func() {
		tx.mu.Unlock()
		// The caller's code may panic; the listeners are told all the same.
		defer func() {
			engine.completeCommitNotification(notification)
			engine.completeCommitNotification(publication)
			if knowledgePolicyChanged != nil {
				knowledgePolicyChanged()
			}
		}()
		if succeeded && afterPublication != nil {
			afterPublication()
		}
	}()

	// Recheck client ownership under the same mutex as the state transition.
	// Only the private accepted-commit continuation may publish a detached tx.
	if err := tx.ensureOperationAllowedLocked(operation); err != nil {
		// A transaction that stays open does not keep the write barrier its
		// begin took for this commit.
		tx.releaseWriteBarrierLocked()
		return err
	}
	// From here on the call ends the transaction, however it is left. Every
	// return has ended it; a panic has not.
	var schemaPublication schemaPublicationLease
	defer func() {
		schemaPublication.release()
		if tx.Status == TxStatusActive {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return
		}
		succeeded = commitErr == nil && tx.Status == TxStatusCommitted
	}()
	if pending := tx.mutationSources.pending; pending != nil {
		if pending.deliveryErr != nil {
			return pending.abortLocked(pending.deliveryErr)
		}
		return tx.abortCommitLocked(fmt.Errorf("pending mutation reads require statement End: %w", ErrInvalidData))
	}
	// An outer decorator can publish this transaction directly instead of
	// committing through its journal decorator. The transaction owns the WAL
	// mutation admission its begin took, so its one commit attaches that
	// admission here and journals the definition it publishes.
	if admission := tx.walMutationAdmission; admission != nil {
		tx.walMutationAdmission = nil
		ctx = context.WithValue(ctx, nativeWALKey{}, admission)
		defer admission.releaseHeld()
	} else if owner := tx.walCommitOwner; tx.onlineNodeIndex != nil && owner != nil {
		// Managed commits may enter directly. Reacquire the WAL before
		// exclusive storage admission, unless the WAL wrapper already did.
		if held, _ := ctx.Value(nativeWALKey{}).(*nativeWALAdmission); held == nil || held.owner != owner {
			selected, admission, err := owner.beginNativeMutation(ctx)
			if err != nil {
				return tx.abortCommitLocked(err)
			}
			ctx = selected
			defer owner.finishNativeMutation(admission)
		}
	}
	// The engine's write barrier is held through publication, before listener
	// delivery (releaseWriteBarrierLocked): exclusively for a schema transaction, so
	// no data write publishes between its snapshot check and its schema
	// publication; shared otherwise, so Close waits for the commit and a
	// commit that arrives after Close finished fails here without touching
	// Badger.
	if tx.schemaRuntime != nil {
		// A schema commit takes the engine's write barrier exclusively. A data
		// commit that waits for one of this transaction's entity write locks
		// holds the barrier shared, so the locks are released first; their
		// entities are validated at the snapshot again.
		tx.releaseEntityWriteLocksLocked()
		// A read-only MERGE may precede DDL. Release its key reservations
		// before waiting for the exclusive gate for the same reason.
		tx.releaseMergeAdmissionLocked()
	}
	if tx.commitLease == nil {
		// An autocommit schema statement reaches this commit already holding the
		// exclusive lease its begin took before the snapshot, and publishes under
		// it: the window it validated covers the whole statement.
		lease, writeErr := tx.engine.beginBarrierWrite(ctx, tx.schemaRuntime != nil, false)
		if writeErr != nil {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return writeErr
		}
		tx.commitLease = &lease
	}

	if tx.namespace != "" && (len(tx.pendingWrites) > 0 || len(tx.operations) > 0 || tx.schemaRuntime != nil) {
		if err := tx.engine.pendingNamespaceConflict(tx.namespace); err != nil {
			return tx.abortCommitLocked(err)
		}
	}

	if len(tx.operations) > 0 && tx.engine.prefixDroppedSince(tx.lifecycleSeq, tx.namespace) {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return fmt.Errorf("%w: namespace %q was deleted or rewritten by maintenance after the transaction began", ErrConflict, tx.namespace)
	}
	if tx.onlineNodeIndex != nil {
		if tx.schemaRuntime == nil {
			return tx.abortCommitLocked(ErrInvalidData)
		}
		// Direct schema writers use the namespace publication gate. Hold
		// it while validating the old definition and until publication.
		lease, err := tx.schemaAdmission.beginSchemaPublication(ctx)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		schemaPublication = lease
		if err := tx.reconcileOnlineNodeIndexLocked(ctx); err != nil {
			return tx.abortCommitLocked(err)
		}
	} else if tx.schemaRuntime != nil && tx.engine.currentMVCCReadVersion(tx.namespace).CommitSequence != tx.readTS.CommitSequence {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return fmt.Errorf("schema snapshot changed before commit: %w", ErrConflict)
	}

	// Metadata handlers are external code and may interpose a peer commit.
	// Validate optimistically before invoking them, without retaining entity keys.
	// Metadata-free commits retain the single protected validation phase.
	if len(tx.Metadata) > 0 {
		if err := tx.validateCommitLocked(ctx); err != nil {
			return err
		}
		// Log metadata. D-10a bracket-prefix migrated to a transaction_id slog
		// attribute so log aggregators can group commits by transaction without
		// parsing message text.
		tx.engine.log.Debug("transaction committing with metadata",
			"subsystem", "transaction",
			"transaction_id", tx.ID,
			slog.Any("metadata", tx.Metadata),
		)
	}

	// Optimistic validation above preserves ordinary snapshot conflicts. Only
	// the final authoritative phase owns entity keys: an intervening peer may
	// commit before this acquisition, so revalidate under the existing key order.
	// Entity and endpoint authority precedes unique values for every native commit.
	nodes, edges, endpoints, authorityErr := tx.pendingEntityAuthorityKeysLocked(ctx)
	if authorityErr != nil {
		return tx.abortCommitLocked(authorityErr)
	}
	footprint := entityAuthorityFootprint{nodes: nodes, edges: edges, endpoints: endpoints, nodeBodies: nodes, edgeBodies: edges}
	tx.appendMutationSourceAuthorityLocked(&footprint)
	entityKeys, authorityErr := entityCommitKeys(ctx, footprint)
	if authorityErr != nil {
		return tx.abortCommitLocked(authorityErr)
	}
	// The entity lock admission runs on the selected phase scope rather than
	// on the mutable (possibly nil) marker.
	releaseEntityAuthority, authorityErr := tx.engine.GetSchemaForNamespace(tx.namespace).acquireUniqueConstraintCommitLocks(ctx, tx.ID, entityKeys)
	if authorityErr != nil {
		return tx.abortCommitLocked(authorityErr)
	}
	defer releaseEntityAuthority()
	if err := tx.validateReusedNumericIDs(ctx); err != nil {
		return tx.abortCommitLocked(err)
	}
	if err := tx.checkRelationshipDeletionsLocked(ctx); err != nil {
		return tx.abortCommitLocked(err)
	}

	// Acquire per-(label, property, value) commit locks for every unique
	// constraint value touched by this transaction's pending nodes. Held
	// across validateAllConstraints + badgerTx.Commit + the post-commit
	// ApplyUniqueValue calls below so that a peer transaction touching the
	// same constrained value cannot pass validation against an empty cache
	// while we are still committing. Without this lock, two concurrent
	// transactions that both add a node with the same constrained property
	// value both pass deferred validation (cache empty for both), both reach
	// badgerTx.Commit (Badger writes them under distinct node IDs so the KV
	// layer does not detect the conflict), and both call ApplyUniqueValue
	// — the second overwriting the first — leaving the UNIQUE constraint
	// silently violated in storage. See cross_session_merge_unique_test.go
	// for the reproduction.
	var err error
	releaseCommitLocks := func() {}
	if tx.namespace != "" && (len(tx.pendingNodes) != 0 || len(tx.pendingEdges) != 0) {
		schemaForValues := tx.engine.GetSchemaForNamespace(tx.namespace)
		states, err := collectCommitStates(ctx, false, tx.operations)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		nodes := states.takenNodeValues()
		edges := make([]*Edge, 0, len(tx.pendingEdges))
		for _, edge := range tx.pendingEdges {
			edges = append(edges, edge)
		}
		valueKeys, keyErr := schemaForValues.appendConstraintValueKeys(ctx, nil, nodes, edges)
		if keyErr != nil {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return keyErr
		}
		releaseCommitLocks, err = schemaForValues.acquireUniqueConstraintCommitLocks(ctx, tx.ID, valueKeys)
		if err != nil {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return err
		}
	}

	defer releaseCommitLocks()

	if err := tx.validateCommitLocked(ctx); err != nil {
		return err
	}

	temporalTargets, err := tx.bufferTemporalIndexWrites(ctx)
	if err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return fmt.Errorf("buffering temporal index writes: %w", err)
	}

	if err := tx.materializeDeferredEdgesLocked(ctx); err != nil {
		return tx.abortCommitLocked(err)
	}
	// The positional counts are derived here, once, under the entity and
	// endpoint authority held above and before count admission, the buffer
	// hand-over or any physical batch (NOR-213).
	// A large buffered batch of new relationships already checks the stored
	// endpoint bodies before acceptance. Derive its counts from those labels.
	shareEndpointLabels := tx.engine.writeBehindEnabled() && tx.commitMode == CommitModeImplicit &&
		!tx.acceptedApplication && tx.offlineImport == nil && len(tx.pendingEdges) >= positionalLabelReadBatch && len(tx.pendingNodes) == 0 && len(tx.deletedNodes) == 0
	if shareEndpointLabels {
		// Property edits leave the total count unchanged. Do not retain labels
		// for a batch whose counts do not need those endpoint reads.
		var created int64
		for _, delta := range tx.pendingEdgeTypeCountDeltas {
			created += delta
		}
		shareEndpointLabels = created == int64(len(tx.pendingEdges))
	}
	var relabelled []NodeID
	if !shareEndpointLabels {
		relabelled, err = tx.derivePositionalCountDeltasLocked(ctx, nil)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
	}

	// A coherent usage cut may already have replayed ACKs this transaction
	// logically observed before begin. Reuse the existing rebase owner before
	// capturing pairs; its logical MVCC snapshot anchor remains unchanged.
	if tx.replayedSinceBeginLocked() && tx.schemaRuntime == nil && !tx.knowledgeSchemaDirty {
		if err := tx.rebaseBadgerAfterDrainLocked(ctx); err != nil {
			return tx.abortCommitLocked(err)
		}
	}
	// MVCC history, change events, the entity caches and the callbacks all
	// take each entity's final body as storage returns it.
	if err := tx.engine.storeWrittenBodies(ctx, tx.pendingWrites, tx.operations); err != nil {
		return tx.abortCommitLocked(err)
	}

	// The commit's capture mode is decided once, here, before its route and
	// before the journal holds it; its store-limit check and its application
	// use this decision (changeCaptureLocked, NOR-412).
	captureMode, err := tx.changeCaptureLocked(ctx)
	if err != nil {
		return tx.abortCommitLocked(err)
	}
	bufferedCommit := tx.engine.writeBehindEnabled() && tx.engine.writeBehind.bypass.Load() == 0 && tx.commitMode == CommitModeImplicit && tx.schemaRuntime == nil &&
		!tx.knowledgeSchemaDirty && len(temporalTargets) == 0 &&
		(tx.namespace == "" || captureMode == ChangeCaptureOff)

	// Admission (NOR-412, commit_admission.go): where the journal writes
	// records larger than one frame, the write buffer's limit chooses the
	// route here, before the prepared handoff journals the commit and before
	// the route's ordering below depends on the route.
	admitted := tx.engine.journalsLargeRecords()
	if admitted && bufferedCommit {
		bufferedCommit = tx.bufferedForecastFitsLocked()
	}

	if shareEndpointLabels && !bufferedCommit {
		relabelled, err = tx.derivePositionalCountDeltasLocked(ctx, nil)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
	}

	// Key admission (storeKeyLimitErrorLocked, commit_admission.go): the two
	// routes below accept the commit before they write its keys, the write
	// buffer's WAL by journaling the commit its flusher applies later and the
	// prepared hand-off by journaling it before the commit's own batches, so a
	// key the store cannot hold is refused here, while nothing of the commit
	// has been journaled. An accepted application has no such decision left:
	// its record is already journaled.
	if !tx.acceptedApplication && (bufferedCommit || prepare != nil) {
		if err := tx.storeKeyLimitErrorLocked(ctx); err != nil {
			return tx.abortCommitLocked(err)
		}
	}

	// A commit the buffer does not take writes Badger itself: it is ordered
	// after the commits acknowledged before it (orderAfterBufferedCommits), and
	// that ordering owns every rejection it can surface: its drain, the rebase
	// onto the drained heads, and the snapshot-isolation and endpoint
	// revalidation that follow it. It therefore runs before the accepted-commit
	// handoff below, which owns the durable record: a conflict found here is a
	// definite rejection of a commit nothing has journaled, so the caller
	// retries it as an ordinary conflict. Ordering after that handoff turned the
	// same rejection into a post-journal discard, which retains the accepted
	// command's entity authority as recovery-pending and blocks every later
	// writer of those entities.
	var order orderHold
	if !bufferedCommit && tx.engine.writeBehindEnabled() {
		entities, err := operationEntities(ctx, tx.operations)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		entities.relabelled = relabelled
		drained, err := tx.engine.orderAfterBufferedCommits(ctx, &order, entities)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		defer order.release()
		if (drained || tx.replayedSinceBeginLocked()) && tx.schemaRuntime == nil && !tx.knowledgeSchemaDirty {
			if err := tx.rebaseBadgerAfterDrainLocked(ctx); err != nil {
				tx.closeLocked(TxStatusRolledBack, true, nil)
				return err
			}
		}
		// Commits of its endpoints or of a deleted node's relationships,
		// drained or committed directly, may have landed after this commit
		// staged and validated them.
		if err := tx.revalidateEndpointsLocked(ctx, nil); err != nil {
			return tx.abortCommitLocked(err)
		}
	}

	// Preparation hands immutable semantic images to the accepted command owner
	// only after the normal validation/order pipeline, before any commit bytes.
	// The buffered route completes that handoff inside commitBufferedLocked,
	// after the commit's memory reservation and before either journal holds a
	// record of it; the direct route hands off here.
	var preparedContinuation func(context.Context) (context.Context, error)
	if prepare != nil {
		// Body-conflict admission applies to new client decisions only.
		// Accepted replay already owns its validated image; concurrent copies
		// converge on the logical receipt instead of rejecting one another.
		if !bufferedCommit && !tx.acceptedApplication {
			if err := tx.validatePreparedBodyConflictsLocked(ctx, entityKeys); err != nil {
				return tx.abortCommitLocked(err)
			}
		}
		continuePrepared := func(preparationContext context.Context) (context.Context, error) {
			if err := prepare(preparationContext); err != nil {
				return preparationContext, err
			}
			// Successful handoff means the terminal owner accepted the command.
			// Its completion is independent of request and engine-stop cancellation.
			return context.Background(), nil
		}
		// commitBufferedLocked validates endpoints under its mixed stripes,
		// before the prepared handoff. Direct commits already validated
		// under their retained exclusive ordering lease above.
		if bufferedCommit {
			preparedContinuation = continuePrepared
		} else {
			completed, err := continuePrepared(ctx)
			if err != nil {
				return tx.abortCommitLocked(err)
			}
			ctx = completed
		}
	}

	// Plain commits retain the caller lifetime until publication acceptance.
	if err := ctx.Err(); err != nil {
		return tx.abortCommitLocked(err)
	}

	// Write-behind buffering: an implicit autocommit commit with no schema,
	// knowledge-policy or temporal writes is acknowledged after every
	// validation phase above and replayed into Badger by the background
	// flusher. Everything that must fail the statement synchronously has
	// already run by this point. (Commit holds tx.mu, so read the
	// knowledge-policy flag directly instead of HasKnowledgePolicyChanges.)
	// A database that captures changes commits through Badger: its change
	// events are written in the same commit as the data (#937).
	//
	// The buffered core holds this commit's publication position itself: at
	// its entry for an ordinary commit, and only after a prepared commit's
	// handoff accepts, so an unaccepted preparation never parks the global
	// publication queue. It hands that hold to this call's existing defer,
	// which releases it after the transaction mutex and write locks.
	if bufferedCommit {
		// A prepared commit's record is journaled by the handoff above; an
		// accepted application's was journaled before it began.
		return tx.commitBufferedLocked(ctx, admitted, prepare != nil || tx.acceptedApplication, preparedContinuation, &publication, shareEndpointLabels)
	}

	// Buffered replay can run before this function returns, including from
	// the accounting callback itself. Reserve its publication position before
	// either admission path so listeners wait for accounting/admission to
	// finish after every storage lock is released. Failed commits release the
	// same hold without invoking afterPublication.
	publication = tx.engine.holdPublication()

	physicalOperations := tx.physicalOperationsLocked()
	hasWrites := len(physicalOperations) > 0 || len(tx.pendingWrites) > 0 || len(tx.pendingDeletes) > 0
	var version MVCCVersion
	if hasWrites {
		if tx.namespace == "" {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return localizedError(localization.StorageTransactionCommitNamespaceMissing(), nil)
		}
		// A capturing database's commits take its change log in turn, from
		// here until the commit ends (#937).
		if err := tx.beginChangeCaptureLocked(ctx); err != nil {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return err
		}
		// The version is published with the commit's Badger write, or abandoned
		// with its failure: the transaction remembers the writer it was reserved
		// under, whatever batch tx.badgerTx names later.
		version, err = tx.reserveCommitVersionLocked(ctx)
		if err != nil {
			tx.closeLocked(TxStatusRolledBack, true, nil)
			return fmt.Errorf("allocating mvcc commit version: %w", err)
		}
		tx.CommitVersion = version
	}

	// Every commit-phase write goes through the transaction's commit writer.
	// It starts in tx.badgerTx, which carries the transaction's conflict-
	// tracked reads; when a write does not fit there, the commit becomes a
	// large commit whose batches stay invisible until the last one is
	// written (#703). Each new batch becomes tx.badgerTx.
	// Nothing below reads at the transaction's snapshot, so it stops counting
	// as an active snapshot reader before the commit's writes. A superseded
	// version is then archived for other readers (mustArchiveForHistory), not
	// for this transaction's own registration (#911).
	tx.releaseSnapshotReaderLocked()
	tx.indexHold.release() // nor for the index entries this commit replaces

	// Publication releases the MERGE keys first, possibly on another commit's
	// goroutine; the transaction's end repeats that without effect.
	mergeReleases := tx.mergeKeyReleases
	acceptedRelease := tx.commitReleaseAcceptedAuthority
	// A prepared command's acceptance owner already made the semantic decision.
	// The writer runs on the selected phase scope; ordinary commits still use
	// their caller context before publication acceptance.
	cw := tx.engine.newCommitWriter(ctx, tx.badgerDB, tx.badgerTx)
	logicalID := tx.ID
	if tx.commitLogicalID != "" {
		logicalID = tx.commitLogicalID
	}
	cw.configureStoredEntityPublication(logicalID, false)
	if cw.stored != nil && tx.preparedEntityCommit != nil {
		// Preparation already captured both immutable stored images at this
		// transaction's read cut. Publishing the same logical commit must not
		// hydrate every unchanged chunk again for its accounting observer.
		cw.stored.prepared = tx.preparedEntityCommit
	}
	// A commit that staged no entity, no raw key, no schema or runtime state
	// and no temporal entry writes an empty set. Its cache scope is complete
	// and empty, not unknown: declaring it keeps every cache a concurrent
	// read warmed. An unclassified raw write still leaves the scope unknown
	// (cacheWriteScope.complete), and a commit that stages any fact keeps its
	// per-fact revocation below.
	if !hasWrites && len(temporalTargets) == 0 && !tx.knowledgeSchemaDirty && tx.schemaRuntime == nil && len(tx.operations) == 0 && prepare == nil {
		empty := cacheWriteScope{known: true}
		cw.declaredCache = &empty
	}
	// The physical writer owns the same immutable delta for ordinary and large
	// commits. Register it before the timestamp becomes visible; its stage may
	// help an earlier same-key publisher without waiting for that goroutine.
	operations := tx.operations
	cw.entityOperations, cw.entityLogicalID, cw.entityMode = physicalOperations, logicalID, tx.commitMode
	cw.entityCapture = tx.capture
	namespace := tx.namespace
	// The commit's logical frame — the operations it reports — is prepared once
	// here, before the physical materialization that writes the commit and
	// before the publish closure that hands those operations to publication.
	// Both consumers read that one fold instead of folding the operations
	// again.
	logicalFrame, err := prepareCommitFrame(ctx, operations)
	if err != nil {
		return tx.abortCommitLocked(fmt.Errorf("preparing commit publication frame: %w", err))
	}
	// Separate physical folds and acknowledged overlays keep their existing
	// projected read. The materializer rechecks history before using proof.
	validatePrimary := tx.engine.writeBehind == nil && len(tx.cancelledEdgeWrites) == 0 && !tx.engine.mustArchiveForHistory()
	indexBefore, releaseIndexProjection, err := tx.prepareCascadeIndexProjection(ctx, operations, validatePrimary)
	if err != nil {
		return tx.abortCommitLocked(err)
	}
	defer releaseIndexProjection()
	logicalFrame.states.cascadeIndexBefore = indexBefore
	if len(operations) > 0 || tx.knowledgeSchemaDirty {
		schema := engine.GetSchemaForNamespace(namespace)
		// The constraint metadata is captured before the physical commit
		// below can turn large and take the turn of large commits: late key
		// derivation then reads only this immutable view.
		constraints, err := capturePublicationConstraintView(ctx, schema)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		cw.publishKeys, err = appendOperationPublicationKeys(ctx, nil, &constraints, operations)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		if tx.knowledgeSchemaDirty {
			// Match the live schema persister's namespace-only publication.
			// Schema changes invalidate schema dependencies, not entity bodies;
			// an absent declaration would revoke every durable cache instead.
			cw.publishKeys = append(cw.publishKeys, namespaceWriteKey(namespace))
		}
		if len(operations) > 0 {
			notification = engine.queueCommitOperations(nil, nil, notificationAtCommit)
			if notification != nil {
				// Staging owns these operation images. A reader can subscribe late;
				// delivery detaches the shape that reader requests.
				notification.privateImages = true
				capturePublicationOperations(notification, operations)
			}
			cw.notification = notification
		}
		cw.publish = func(images *commitCacheImages) {
			knowledgePolicyChanged = tx.publishKnowledgePolicySchemaLocked()
			engine.publishCommitOperations(logicalFrame, true, true, images)
			releaseEntityAuthority()
			for _, release := range mergeReleases {
				release()
			}
			if acceptedRelease != nil {
				acceptedRelease()
			}

		}
	}
	// The entity and endpoint authority taken above is held until the end.
	cw.besideLarge = true
	// The commit holds the count lock before it is large only when its very last
	// writes make it so. Nothing of it is counted yet: it can give the lock back.
	countsTaken := false
	cw.beforeLarge = func(context.Context) error {
		countsTaken = tx.commitCountsHeld
		tx.releaseEdgeTypeCountLockLocked()
		tx.commitCountsHeld = false
		return nil
	}
	cw.afterLarge = func(ctx context.Context) error {
		if !countsTaken {
			return nil
		}
		return tx.acquireCommitPublicationLocked(ctx)
	}
	cw.onBatch = func(next *badger.Txn) { tx.badgerTx = next }
	tx.commitW = cw
	// A schema-dirty commit publishes a schema definition into the namespace
	// manager. Take that manager's publication gate before the commit's first
	// physical batch and hold it until the definition is published, so a direct
	// persisting schema mutation admitted afterwards reads the published
	// definition instead of one that omits this commit. The wait honors the
	// commit's context, and every exit releases the gate before the deferred
	// callbacks and notifications run.
	if tx.knowledgeSchemaDirty {
		if schemaPublication.schema == nil {
			lease, err := tx.engine.GetSchemaForNamespace(tx.namespace).beginSchemaPublication(ctx)
			if err != nil {
				return tx.abortCommitLocked(err)
			}
			schemaPublication = lease
		}
		blob, err := EncodeSchemaDefinition(tx.knowledgeSchemaDefinition)
		if err != nil {
			return tx.abortCommitLocked(err)
		}
		cw.schemaJournal = &SnapshotSchema{Namespace: tx.namespace, Definition: blob}
	}
	defer cw.releaseLargeTurn()
	if err := tx.settleWriterLocked(ctx, cw); err != nil {
		return tx.abortCommitLocked(err)
	}
	if hasWrites {
		cw.txn.ReserveWrites(min(len(tx.pendingWrites)+len(tx.pendingDeletes), maxStagedWriteReservation))
		// The commit materializes the frame it writes: the logical frame it
		// prepared once, unless a cancelled relationship write left the physical
		// operations without operations the logical ones name.
		physicalFrame, err := tx.physicalCommitFrame(ctx, logicalFrame, physicalOperations)
		if err != nil {
			return tx.abortCommitLocked(fmt.Errorf("preparing mvcc commit state: %w", err))
		}
		materialization := mvccCommitMaterialization{writer: &cw.batchWriter, version: version, frame: physicalFrame}
		if err := tx.engine.materializeMVCCCommit(ctx, materialization); err != nil {
			return tx.abortCommitLocked(fmt.Errorf("materializing mvcc commit state: %w", err))
		}
		if err := tx.writeChangeEventsLocked(ctx, &cw.batchWriter, physicalOperations, version.CommitTimestamp); err != nil {
			return tx.abortCommitLocked(fmt.Errorf("writing change events: %w", err))
		}
	}
	if err := tx.flushBufferedWrites(ctx, &cw.batchWriter); err != nil {
		return tx.abortCommitLocked(fmt.Errorf("flushing buffered writes: %w", err))
	}
	if err := tx.engine.refreshTemporalCurrentPointers(ctx, &cw.batchWriter, temporalTargets, temporalPointerState{pending: tx.pendingNodes, deleted: tx.deletedNodes}); err != nil {
		return tx.abortCommitLocked(fmt.Errorf("refreshing temporal current pointers: %w", err))
	}

	// Scalar count deltas ride the commit's own transaction (blind unique
	// keys, no conflict risk) so each statement passes through Badger's
	// commit queue once instead of once for data and once per count tier
	// (PR #1043 retest @39f0f03f, issue C). The positional (label, type)
	// tier stays a read-modify-write after finish below, under its lock.
	if err := tx.writeScalarCountDeltasInCommitLocked(ctx, &cw.batchWriter); err != nil {
		return tx.abortCommitLocked(fmt.Errorf("staging scalar count deltas in commit: %w", err))
	}

	// Stage the monotonic ID-counter high-water marks for out-of-txn
	// persistence (persistCounters, below, in a fresh transaction). Writing
	// these metadata keys inside tx.badgerTx would put concurrent commits on
	// shared Badger keys, causing concurrent commits to race on Badger's
	// optimistic conflict check and surface "Transaction Conflict" instead
	// of the genuine commit-time UNIQUE shape; the property-key tokens are
	// persisted outside it for the same reason (commitWriter.finish).
	// Materialization can allocate numIDs, so this follows it.
	tx.counterMax[0], tx.counterMax[1] = tx.engine.idDict.flushTxnCounters(tx.badgerTx)
	tx.countersWriter = tx.badgerTx

	// From here to the end of the tail the derived counts this commit
	// changes stay locked; see acquireCommitPublicationLocked. A large commit has
	// written its other batches by now; a rebuild reads at the published timestamp
	// and sees none of them. Taken only after the write, the
	// lock would let a rebuild of the counts run in between: it would count this
	// commit's relationships, and the commit would add them a second time.
	if err := tx.acquireCommitPublicationLocked(ctx); err != nil {
		return tx.abortCommitLocked(err)
	}

	// Commit Badger transaction (atomic!). A large commit writes its last
	// batch and only then becomes visible, all at once.
	if err := cw.finish(); err != nil {
		if !errors.Is(err, errPersistingTokens) && !errors.Is(err, badger.ErrConflict) {
			err = fmt.Errorf("badger commit failed: %w", err)
		}
		return tx.abortCommitLocked(err)
	}
	schemaPublication.release()
	schemaPublication = schemaPublicationLease{}
	// Later acknowledgements must order after this committed image.
	order.release()
	runCommitTailHook()
	tx.completeCommitLocked()

	// Cache, index, unique-value and logical revision publication completed in
	// the writer's ordered memory-only stage. Durable follow-ups remain above;
	// listeners become ready only in the outer lock/admission release owner.

	// ACID GUARANTEE: Force fsync for EXPLICIT transactions only.
	// Explicit COMMIT must be durable before we return success (user asked
	// for a transaction, they get ACID-D). Implicit transactions (one per
	// Cypher statement under an auto-commit Bolt session) rely on the
	// session-end flush and the async engine's batched syncs — forcing an
	// Msync here once per UNWIND batch amplifies the syscall cost linearly
	// in batch count with no observable durability benefit over the
	// coalesced path. In-memory mode has no disk to sync.
	if !tx.engine.IsInMemory() && tx.commitMode == CommitModeExplicit {
		if err := tx.engine.Sync(); err != nil {
			// Transaction is committed in Badger but fsync failed.
			// Log error but don't rollback - data is in Badger's WAL.
			// D-10a transaction_id slog attribute replaces the prior bracket prefix.
			tx.engine.log.Warn("fsync failed after commit",
				"subsystem", "transaction",
				"transaction_id", tx.ID,
				slog.Any("error", err),
			)
		}
	}

	tx.closeLocked(TxStatusCommitted, false, nil)
	return nil

}

// completeCommitLocked settles what a written commit still owes once it is
// published: its dictionary entries, its number in the change log, the
// positional counts and the ID counters. The commit calls it on its way out; if
// a panic keeps it from that, the end of the transaction does
// (completeLeftCommitLocked). It needs the count lock, held since before the
// commit's write.
func (tx *BadgerTransaction) completeCommitLocked() {
	writer := tx.commitW
	if writer == nil || writer.completed {
		return
	}
	writer.completed = true
	tx.engine.idDict.markTxnCommitted(tx.countersWriter)
	tx.countersWriter = nil
	tx.endChangeCaptureLocked(true)

	// Scalar label and edge-type count deltas were written atomically with
	// the entity commit above (writeScalarCountDeltasInCommitLocked); a
	// conflict there already aborted the whole commit, so there is no
	// separate follow-up transaction for them. The positional (label, type)
	// tier is still a read-modify-write on shared absolute keys, applied
	// below under edgeTypeCountWriteMu: release first lets concurrent
	// commits run the positional update without the lock, causing Badger
	// conflicts, a rebuild storm, and ~2x counts (PR #1043 item #2).

	// Persist the positional counters only after the entity and index writes
	// commit, serialized under edgeTypeCountWriteMu so typed-count readers
	// never observe the publication gap. A metadata failure must not turn a
	// successful user commit into an apparent rollback — rebuild from the
	// committed edge-type index immediately; startup verification remains
	// the final recovery boundary.
	// Data is already durable. Retain the metadata tail's accepted lifetime:
	// caller cancellation cannot veto counts or their repair after publication.
	completionContext := context.WithoutCancel(writer.ctx)
	if err := tx.engine.applyEdgeTypeLabelCountDeltasLocked(completionContext, tx.pendingEdgeTypeLabelCountDeltas); err != nil {
		if repairErr := tx.engine.rebuildAuthoritativeEdgeTypeCountsLocked(completionContext); repairErr != nil {
			tx.engine.log.Error("failed to repair derived (label, type) counts after transaction commit",
				"subsystem", "transaction",
				"transaction_id", tx.ID,
				slog.Any("update_error", err),
				slog.Any("repair_error", repairErr),
			)
		} else {
			tx.engine.log.Warn("repaired derived (label, type) counts after delta update failed",
				"subsystem", "transaction",
				"transaction_id", tx.ID,
				slog.Any("error", err),
			)
		}
	}
	tx.releaseEdgeTypeCountLockLocked()

	// Keep ID counters outside the user transaction conflict set.
	tx.engine.idDict.persistCounters(tx.engine.db, tx.counterMax[0], tx.counterMax[1])
}

// completeLeftCommitLocked completes a written commit that a panic or an error
// has left. Such a commit still holds the count lock, so asking for it here
// takes nothing: it states what completeCommitLocked needs on this way. The
// normal way does not ask again, so that the census still sees a commit that did
// not take the lock before its write.
func (tx *BadgerTransaction) completeLeftCommitLocked() {
	writer := tx.commitW
	if writer == nil || writer.completed {
		return
	}
	if err := tx.acquireCommitPublicationLocked(context.WithoutCancel(writer.ctx)); err != nil {
		tx.engine.log.Error("count lock not taken after transaction commit", "subsystem", "transaction", "transaction_id", tx.ID, slog.Any("error", err))
		return
	}
	tx.completeCommitLocked()
}

// validateCommitLocked keeps both optimistic and protected validation on the
// same constraint/conflict and consumer error-classification owner.
func (tx *BadgerTransaction) validateCommitLocked(ctx context.Context) error {
	// Accepted commands were validated before their durable decision.
	// Native application retries do not re-admit user constraints.
	if tx.acceptedApplication {
		return nil
	}
	if err := tx.validateRecordedConstraintAdmissions(ctx); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return err
	}
	ctx = tx.constraintAdmissionContext(ctx)
	if err := tx.resolveConnectedDeletesLocked(ctx); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return err
	}

	if err := tx.validateMutationPreimagesLocked(ctx); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		return err
	}

	if err := tx.validateAllConstraints(ctx); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		var admission *constraintAdmissionError
		if errors.As(err, &admission) {
			return err
		}
		// Wire contract: prefix "constraint violation:" is matched by downstream Bolt classifiers.
		// See docs/plans/consumer-pinned-error-contract-plan.md §2.1.
		return localizedError(localization.StorageTransactionConstraintViolation(err), err)
	}

	if err := tx.validateSnapshotIsolationConflicts(ctx); err != nil {
		tx.closeLocked(TxStatusRolledBack, true, nil)
		// MERGE-on-same-unique-value race: surface as the consumer-
		// pinned constraint-violation wire shape so retry classifiers
		// see the same prefix as a validate-time UNIQUE failure. The
		// generic SI conflict shape stays unwrapped.
		var cv *ConstraintViolationError
		if errors.As(err, &cv) && cv.Type == ConstraintUnique {
			return localizedError(localization.StorageTransactionConstraintViolation(err), err)
		}
		return err
	}

	return nil
}
