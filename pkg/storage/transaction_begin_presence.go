package storage

// ID admission context: storage-format-owners lane (Codex), 1 November 2026.

import (
	"context"
	"sync"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// transactionBeginPresence retains immutable commit prefixes, not a copy of
// the graph or an observation map populated by ordinary reads. Retired
// generations remain charged to their existing memory leases until unpinned.
type transactionBeginPresence struct {
	mu          sync.RWMutex
	released    bool
	buffer      *WriteBehindBuffer
	active      *CommitBuffer
	commits     []bufferedCommit
	draining    []*CommitBuffer
	drainingBuf [2]*CommitBuffer
	prev, next  *transactionBeginPresence
	listed      bool
	once        sync.Once

	// states are the entities of commits that were asked for, or all of them
	// once resolved (activeState).
	searchMu sync.Mutex
	resolved bool
	states   map[mutationSourceKey]bufferedEntityState
}

// pinTransactionBeginLocked runs under the canonical read-view retirement
// boundary, together with capture of the physical oracle timestamp.
func (w *WriteBehindBuffer) pinTransactionBeginLocked() (*transactionBeginPresence, error) {
	if w == nil {
		return nil, nil
	}
	w.beginPresenceMu.Lock()
	defer w.beginPresenceMu.Unlock()
	if w.beginPresenceClosed {
		return nil, ErrStorageClosed
	}
	presence := &transactionBeginPresence{buffer: w, active: w.queue.ActiveLocked(), listed: true}
	presence.commits = w.queue.ActiveLocked().commits[:len(w.queue.ActiveLocked().commits):len(w.queue.ActiveLocked().commits)]
	w.queue.ActiveLocked().beginPins.Add(1)
	presence.draining = presence.drainingBuf[:0]
	for i := len(w.queue.DrainingLocked()) - 1; i >= 0; i-- {
		generation := w.queue.DrainingLocked()[i]
		generation.beginPins.Add(1)
		presence.draining = append(presence.draining, generation)
	}
	presence.next = w.beginPresences
	if w.beginPresences != nil {
		w.beginPresences.prev = presence
	}
	w.beginPresences = presence
	return presence, nil
}

// holdsVersion reports whether the captured buffer prefix holds a commit of
// namespace with version: the transaction's cut acknowledged it.
func (presence *transactionBeginPresence) holdsVersion(namespace string, version MVCCVersion) bool {
	if presence == nil {
		return false
	}
	presence.mu.RLock()
	defer presence.mu.RUnlock()
	if presence.released {
		return false
	}
	if commitsHoldVersion(presence.commits, namespace, version.CommitSequence) {
		return true
	}
	for _, generation := range presence.draining {
		if generation.holdsVersion(namespace, version.CommitSequence) {
			return true
		}
	}
	return false
}

// holdsVersion reports whether the generation holds a commit of namespace
// with sequence. A retired generation's commits are complete and immutable;
// the active generation is asked through the prefix a presence captured.
func (generation *CommitBuffer) holdsVersion(namespace string, sequence uint64) bool {
	return commitsHoldVersion(generation.commits, namespace, sequence)
}

func commitsHoldVersion(commits []bufferedCommit, namespace string, sequence uint64) bool {
	for i := range commits {
		if commits[i].namespace == namespace && commits[i].version.CommitSequence == sequence {
			return true
		}
	}
	return false
}

func (presence *transactionBeginPresence) release() {
	if presence == nil {
		return
	}
	presence.once.Do(func() {
		presence.mu.Lock()
		defer presence.mu.Unlock()
		w := presence.buffer
		w.beginPresenceMu.Lock()
		if presence.listed {
			if presence.prev != nil {
				presence.prev.next = presence.next
			} else {
				w.beginPresences = presence.next
			}
			if presence.next != nil {
				presence.next.prev = presence.prev
			}
			presence.prev, presence.next, presence.listed = nil, nil, false
		}
		w.beginPresenceMu.Unlock()
		presence.active.releaseBeginPin()
		for _, generation := range presence.draining {
			generation.releaseBeginPin()
		}
		presence.active, presence.commits, presence.draining, presence.buffer, presence.states = nil, nil, nil, nil, nil
		clear(presence.drainingBuf[:])
		presence.released = true
	})
}

func (w *WriteBehindBuffer) releaseTransactionBegins() {
	w.beginPresenceMu.Lock()
	w.beginPresenceClosed = true
	var presences []*transactionBeginPresence
	for presence := w.beginPresences; presence != nil; presence = presence.next {
		presences = append(presences, presence)
	}
	w.beginPresenceMu.Unlock()
	for _, presence := range presences {
		presence.release()
	}
}

func (generation *CommitBuffer) releaseBeginPin() {
	if generation.beginPins.Add(-1) == 0 && generation.queueRetired.Load() {
		generation.releaseMemoryLeases()
	}
}

func (generation *CommitBuffer) releaseMemoryLeases() {
	if generation.leasesReleased.CompareAndSwap(false, true) {
		for _, commit := range generation.commits {
			commit.memoryLease.Release()
		}
	}
}

// beginTransactionSnapshot transfers the canonical long-lived read lease to
// the native frame. Both the physical cut and buffered prefix are captured
// under the existing retirement lock; failure releases both resources. BEGIN
// does not read any entity population, so its empty ID scope leaves admission
// to each subsequent bound, prefix-scoped or global operation.
//
// ctx is the beginning request's admission context: the physical cut, the
// read-view admission and the buffered prefix capture all run on it, so a
// canceled BEGIN returns its own error instead of capturing a snapshot. The
// frame keeps the captured lease, not ctx.
func (b *BadgerEngine) beginTransactionSnapshot(ctx context.Context, db *managedBadgerDB) (*badger.Txn, uint64, *transactionBeginPresence, error) {
	var presence *transactionBeginPresence
	var captureErr error
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
		presence, captureErr = w.pinTransactionBeginLocked()
	}, readViewOptions{longLived: true, scopeKind: readNodeIDsScope})
	if err == nil {
		err = captureErr
	}
	if err == nil && view.db != db {
		err = ErrStorageClosed
	}
	// Recheck after pinning. A BEGIN admitted before replacement may
	// acquire its physical view during the derived-state rebuild.
	if err == nil {
		err = db.oracle.checkQueryAdmission()
	}
	if err != nil {
		if view != nil {
			view.Close()
		}
		presence.release()
		return nil, 0, nil, err
	}
	return db.newTxnAt(view.readTs, false), view.readTs, presence, nil
}

func (tx *BadgerTransaction) missingEndpointWriteTargetLocked(ctx context.Context, endpoint NodeID) error {
	kind, id := endpointEntity(endpoint)
	return tx.missingWriteTargetLocked(ctx, kind, id)
}

// missingWriteTargetLocked distinguishes an observed target deleted by a
// peer from a target absent at begin or deleted by this frame itself.
func (tx *BadgerTransaction) missingWriteTargetLocked(ctx context.Context, kind bufferedEntityKind, id string) error {
	var key []byte
	if kind == bufferedNodeEntity {
		if _, ownDelete := tx.deletedNodes[NodeID(id)]; ownDelete {
			return ErrNotFound
		}
		key = nodeKey(NodeID(id))
	} else {
		if _, ownDelete := tx.deletedEdges[EdgeID(id)]; ownDelete {
			return ErrNotFound
		}
		key = edgeKey(EdgeID(id))
	}
	found, present, err := tx.beginPresence.readBufferedBeginPresence(ctx, kind, id)
	if err != nil {
		return err
	}
	if !found && tx.snapshotTx != nil {
		_, err := tx.snapshotTx.Get(key)
		if err != nil && err != badger.ErrKeyNotFound {
			return err
		}
		present = err == nil
	}
	if !present {
		return ErrNotFound
	}
	if kind == bufferedNodeEntity {
		return localizedError(localization.StorageTransactionNodeChanged(id), ErrConflict)
	}
	return localizedError(localization.StorageTransactionEdgeChanged(id), ErrConflict)
}
