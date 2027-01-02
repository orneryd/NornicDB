package storage

import (
	"context"
	"log/slog"
	"time"
)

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
	tx.closeMutationReadPhasesLocked()
	if pending := tx.mutationSources.pending; pending != nil {
		pending.closeLocked()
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
	tx.embeddingRule, tx.marked = nil, false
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
