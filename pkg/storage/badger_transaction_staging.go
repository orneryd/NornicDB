package storage

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// kvWriter is the write target of the helpers that allocate numeric IDs
// (resolveOrAllocate*NumIDInTxn and the index-key builders on top of them)
// and archive superseded MVCC bodies. It is either a *badger.Txn, which the
// engine's own writes and the commit phase pass, or a transaction's stagedKV,
// which its statement-time operations pass.
type kvWriter interface {
	Set(key, value []byte) error
	Delete(key []byte) error
	NewIterator(opt badger.IteratorOptions) *badger.Iterator
	ReadTs() uint64
}

// stagedKV is a BadgerTransaction seen as a kvWriter. Its writes join the
// transaction's buffered writes (pendingWrites / pendingDeletes), which
// Commit writes in as many Badger batches as the transaction needs; reads
// and iteration go to the transaction's Badger transaction. Staging keeps
// statement-time writes out of that Badger transaction, so no statement can
// outgrow Badger's per-batch limit before commit (#703). Converting a
// *BadgerTransaction to *stagedKV is free.
type stagedKV BadgerTransaction

func (tx *BadgerTransaction) staged() *stagedKV { return (*stagedKV)(tx) }

// stageEdgeBodyLocked transfers a newly encoded record directly to the
// transaction and returns it for index maintenance.
func (tx *BadgerTransaction) stageEdgeBodyLocked(edge *Edge) (encodedEdgeFrame, error) {
	staged := tx.staged()
	frame, err := tx.engine.edgeFrameInTxn(staged, namespaceForEdgeID(edge.ID), edge, false)
	if err != nil {
		return encodedEdgeFrame{}, localizedError(localization.StorageClientEdgeEncodeFailed(err), err)
	}
	if err = staged.Set(edgeKey(edge.ID), frame.data); err != nil {
		return encodedEdgeFrame{}, err
	}
	return frame, nil
}

func (tx *BadgerTransaction) bufferEdgePhysicalWritesLocked(edge *Edge) error {
	frame, err := tx.stageEdgeBodyLocked(edge)
	if err != nil {
		return err
	}
	staged := tx.staged()
	edgeNum, err := resolveOrAllocateNumericIDInTxn(tx.engine.idDict, staged, edge.ID)
	if err != nil {
		return fmt.Errorf("outgoing index: %w", err)
	}
	// Detach the header so neither adjacency value retains the properties.
	header := append([]byte(nil), frame.data[:frame.headerEnd]...)
	if err := staged.Set(outgoingIndexKey(frame.startNum, edgeNum), header); err != nil {
		return err
	}
	if err := staged.Set(incomingIndexKey(frame.endNum, edgeNum), header); err != nil {
		return err
	}
	if err := staged.Set(edgeTypeIndexKey(edge.Type, edgeNum), []byte{}); err != nil {
		return err
	}
	if err := writeEdgeBetweenIndexesByNumber(staged, edge, frame.startNum, frame.endNum, edgeNum); err != nil {
		return fmt.Errorf("edge-between index: %w", err)
	}
	return nil
}

func (tx *BadgerTransaction) materializeDeferredEdgeLocked(identifier EdgeID) error {
	if _, deferred := tx.deferredEdgeWrites[identifier]; !deferred {
		return nil
	}
	if err := tx.bufferEdgePhysicalWritesLocked(tx.pendingEdges[identifier]); err != nil {
		return err
	}
	delete(tx.deferredEdgeWrites, identifier)
	return nil
}

// reserveEdgeWrites anticipates the known shape of a relationship batch.
// New edges ordinarily add the body, five index entries and two dictionary
// entries. Cap the reservation and copy only when the existing map is small.
func (tx *BadgerTransaction) reserveEdgeWrites(edges int) {
	if edges < 128 || len(tx.pendingWrites) > edges {
		return
	}
	staged := make(map[string][]byte, len(tx.pendingWrites)+8*min(edges, 16*1024))
	maps.Copy(staged, tx.pendingWrites)
	tx.pendingWrites = staged
}

func (tx *BadgerTransaction) materializeDeferredEdgesLocked(ctx context.Context) error {
	if len(tx.deferredEdgeWrites) == 0 {
		return nil
	}
	tx.reserveEdgeWrites(len(tx.deferredEdgeWrites))
	for _, operation := range tx.operations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if operation.Type != OpCreateEdge {
			continue
		}
		if err := tx.materializeDeferredEdgeLocked(operation.EdgeID); err != nil {
			return err
		}
	}
	return nil
}

func (tx *BadgerTransaction) physicalOperationsLocked() []Operation {
	if len(tx.cancelledEdgeWrites) == 0 {
		return tx.operations
	}
	operations := make([]Operation, 0, len(tx.operations))
	for _, operation := range tx.operations {
		if _, cancelled := tx.cancelledEdgeWrites[operation.EdgeID]; cancelled &&
			(operation.Type == OpCreateEdge || operation.Type == OpDeleteEdge) {
			continue
		}
		operations = append(operations, operation)
	}
	return operations
}

// readWriteTargetLocked reads the stored node an update or a delete replaces.
// The image stays private to the transaction, so it may refer to the body
// cache's values (readNodeItemInTxn).
func (tx *BadgerTransaction) readWriteTargetLocked(ctx context.Context, id NodeID) (*Node, error) {
	tx.readingWriteTarget = true
	defer func() { tx.readingWriteTarget = false }()
	return tx.getCommittedNodeLocked(ctx, id)
}

// snapshotNodeCopyLocked copies a node the transaction keeps from its snapshot
// for the read in progress. A write target stays private, so it refers to the
// texts, lists and chunk vectors of the kept node.
func (tx *BadgerTransaction) snapshotNodeCopyLocked(node *Node) *Node {
	if !tx.readingWriteTarget {
		return copyNode(node)
	}
	return privateImage(node, node.ChunkEmbeddings, node.Properties)
}

// releaseStagedImagesLocked lets go of every image and operation the ended
// transaction staged. Publication, the write-behind buffer and listeners hold
// what they need themselves, while a session, a statement's result or a cursor
// may keep the ended transaction for as long as it likes.
func (tx *BadgerTransaction) releaseStagedImagesLocked() {
	tx.endedOperations = tx.operationCountLocked()
	tx.operations, tx.pendingCreatePositions, tx.createsIndexedThrough = nil, nil, 0
	tx.pendingNodes, tx.pendingEdges = nil, nil
	tx.pendingIndex, tx.pendingAdjacency, tx.pendingBetween = nil, nil, nil
	tx.edgeCreateNoOps, tx.deferredEdgeWrites, tx.cancelledEdgeWrites = nil, nil, nil
	tx.deletedNodes, tx.deletedEdges, tx.connectedDeletes = nil, nil, nil
	tx.droppedEmbeddings, tx.nodeHeadCache = nil, nil
	tx.pendingWrites, tx.pendingDeletes = nil, nil
	tx.reusedNumericIDs = nil
	tx.commitReleaseAcceptedAuthority = nil
}

// Set stages key = value. Like Badger's Txn.Set, it keeps value without
// copying it; the caller must not modify it afterwards.
func (s *stagedKV) Set(key, value []byte) error {
	tx := (*BadgerTransaction)(s)
	keyStr := string(key)
	delete(tx.pendingDeletes, keyStr)
	tx.pendingWrites[keyStr] = value
	return nil
}

// Delete stages the deletion of key.
func (s *stagedKV) Delete(key []byte) error {
	(*BadgerTransaction)(s).bufferDelete(key)
	return nil
}

// NewIterator iterates the transaction's Badger transaction. Staged writes
// are not visible to it.
func (s *stagedKV) NewIterator(opt badger.IteratorOptions) *badger.Iterator {
	(*BadgerTransaction)(s).writerReadsIncompleteLocked()
	return (*BadgerTransaction)(s).badgerTx.NewIterator(opt)
}

// ReadTs is the read timestamp of the transaction's Badger transaction.
func (s *stagedKV) ReadTs() uint64 { return (*BadgerTransaction)(s).badgerTx.ReadTs() }

// kvWriterTxn returns the Badger transaction w belongs to: the key under
// which the ID and property-key dictionaries stage counters for it.
func kvWriterTxn(w kvWriter) *badger.Txn {
	if s, ok := w.(*stagedKV); ok {
		return s.badgerTx
	}
	return w.(*badger.Txn)
}

// kvStagedDeleted reports whether w has staged the deletion of key, which
// its iterator does not reflect. A *badger.Txn's iterator already hides its
// own deletions.
func kvStagedDeleted(w kvWriter, key []byte) bool {
	if s, ok := w.(*stagedKV); ok {
		return s.pendingDeletes[string(key)]
	}
	return false
}

// kvHas reports whether key exists for w, staged writes included.
func kvHas(w kvWriter, key []byte) (bool, error) {
	var txn *badger.Txn
	if s, ok := w.(*stagedKV); ok {
		if s.pendingDeletes[string(key)] {
			return false, nil
		}
		if _, ok := s.pendingWrites[string(key)]; ok {
			return true, nil
		}
		txn = s.badgerTx
	} else {
		txn = w.(*badger.Txn)
	}
	_, err := txn.Get(key)
	if s, ok := w.(*stagedKV); ok && (err == nil || errors.Is(err, badger.ErrKeyNotFound)) {
		(*BadgerTransaction)(s).noteWriterReadLocked(key, err)
	}
	if errors.Is(err, badger.ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, err
}

// acquireCommitPublicationLocked takes the count locks a commit needs from
// the moment its writes can reach Badger until they are published. Scalar
// label and edge-type count changes append unique delta keys (blind writes,
// never conflicting), so they need no lock; the positional (label, type)
// tier still read-modify-writes its absolute keys and keeps the
// edgeTypeCountWriteMu across the follow-up transaction.
//
// The engine's write barrier is taken earlier, at the start of Commit
// (commitReleaseWrite). A commit takes the count locks just before its Badger
// commit, a large one before its last batch (lock order: write barrier, turn of
// large commits, count locks, commit gate). Idempotent.
func (tx *BadgerTransaction) acquireCommitPublicationLocked(ctx context.Context) error {
	if tx.commitCountsHeld {
		return nil
	}
	if len(tx.pendingEdgeTypeLabelCountDeltas) > 0 {
		// The count-lock admission runs on the selected non-nil phase scope.
		if err := tx.engine.edgeTypeCountWriteMu.LockContext(ctx); err != nil {
			return err
		}
		tx.commitEdgeTypeCounts = true
	}
	tx.commitCountsHeld = true
	return nil
}

func (tx *BadgerTransaction) releaseEdgeTypeCountLockLocked() {
	if tx.commitEdgeTypeCounts {
		tx.commitEdgeTypeCounts = false
		tx.engine.edgeTypeCountWriteMu.Unlock()
	}
}

// writeScalarCountDeltasInCommitLocked writes the commit's scalar label and
// edge-type count deltas into the commit writer, atomic with the entity and
// index writes. The scalar tiers append unique delta keys (blind writes, never
// conflicting), so they need no count lock and never join the user
// transaction's conflict set. Writing them here instead of in separate
// follow-up transactions removes a second pass through Badger's commit queue
// per statement (PR #1043 retest @39f0f03f, issue C) and closes the
// publication gap where committed entities were briefly visible without their
// deltas.
func (tx *BadgerTransaction) writeScalarCountDeltasInCommitLocked(ctx context.Context, w *batchWriter) error {
	for key, delta := range tx.pendingLabelCountDeltas {
		if err := w.write(ctx, func(t *badger.Txn) error {
			return tx.engine.adjustLabelCountInTxn(t, key.namespace, key.label, delta)
		}); err != nil {
			return err
		}
	}
	for key, delta := range tx.pendingEdgeTypeCountDeltas {
		if err := w.write(ctx, func(t *badger.Txn) error {
			return tx.engine.adjustEdgeTypeCountInTxn(t, key.namespace, key.edgeType, delta)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (tx *BadgerTransaction) releaseWriteBarrierLocked() {
	if lease := tx.commitLease; lease != nil {
		tx.commitLease = nil
		lease.release()
	}
}

// adoptWALMutationAdmission gives this transaction the journal mutation
// admission its begin took. The transaction owns it from here, and closeLocked
// releases it if no commit takes it first.
func (tx *BadgerTransaction) adoptWALMutationAdmission(admission *nativeWALAdmission) {
	if admission == nil {
		return
	}
	tx.mu.Lock()
	tx.walMutationAdmission = admission
	tx.mu.Unlock()
}

// takeWALMutationAdmission transfers the admission to this transaction's single
// commit: the commit's own release path owns it from here, and a later terminal
// outcome has nothing left to release.
func (tx *BadgerTransaction) takeWALMutationAdmission() *nativeWALAdmission {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	admission := tx.walMutationAdmission
	tx.walMutationAdmission = nil
	return admission
}

// abortCommitLocked ends a commit that failed (closeLocked) and reports it, with
// the failure to roll back a large commit if there was one. It is the one place a Badger write
// conflict found while committing (a peer committed between the snapshot
// validation and the write, whether on an ordinary commit or a large
// commit's first batch) becomes the commit-conflict error.
func (tx *BadgerTransaction) abortCommitLocked(err error) error {
	if errors.Is(err, badger.ErrConflict) && !errors.Is(err, ErrConflict) {
		err = commitConflictError(err)
	}
	if abortErr := tx.closeLocked(TxStatusRolledBack, true, nil); abortErr != nil {
		err = fmt.Errorf("%w (%w)", err, abortErr)
	}
	return err
}
