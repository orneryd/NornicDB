// Package storage provides storage engine implementations for NornicDB.
package storage

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"

	"github.com/orneryd/hbdb"
)

// Stats and Lifecycle
// ============================================================================

// NodeCount returns the total number of valid, decodable nodes.
// This is consistent with AllNodes() - only counts nodes that can be successfully decoded.
// Corrupted or incompatible node entries are not counted.
func (b *BadgerEngine) NodeCount(ctx context.Context) (int64, error) {
	// A counter read has no materialization step to cancel, but a canceled
	// request must not be answered with a successful count: it already owns no
	// result, and reporting one would let a canceled statement publish a total.
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := b.pendingNamespaceConflict(""); err != nil {
		return 0, err
	}

	if err := b.totalCountWriteMu.RLockContext(ctx); err != nil {
		return 0, err
	}
	defer b.totalCountWriteMu.RUnlock()
	if err := b.ensureOpen(false); err != nil {
		return 0, err
	}

	count := b.nodeCount.Load()
	// The atomic counter advances when the flusher lands a generation, not
	// at ACK: fold in the buffered delta so the count is read-your-writes
	// (PR #1043 read-overlay parity).
	if b.writeBehind != nil {
		delta, err := b.writeBehind.totalCountDeltaForPrefix(ctx, "", false)
		if err != nil {
			return 0, err
		}
		count += delta
	}
	return count, nil
}

// adjacencyCountRequest binds direction and ID without constructing an index
// key before lifecycle admission. It is used only by the public degree adapters.
type adjacencyCountRequest struct {
	nodeID   NodeID
	incoming bool
}

// countByPrefix counts records whose ID key starts with the given ID prefix.
// NodeCountByPrefix and EdgeCountByPrefix are thin wrappers over this kernel;
// the two differ only in the key-type byte and the namespace count cache.
// An explicitly supplied adjacency request admits and counts the raw index;
// it neither consults namespace caches nor changes
// the degree API convention of returning the count while discarding view errors
// (HARD_CONVERGENCE.md item 5: node/edge twin consolidation).
// Author: storage-format-owners lane (Codex), 1 November 2026.
func (b *BadgerEngine) countByPrefix(ctx context.Context, prefix string, keyType byte, cache map[string]int64, adjacency ...adjacencyCountRequest) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	readPrefix := prefix
	if len(adjacency) > 0 {
		readPrefix = string(adjacency[0].nodeID)
	}
	if err := b.pendingPrefixConflict(readPrefix); err != nil {
		return 0, err
	}

	if len(adjacency) == 0 {
		if err := b.ensureOpen(false); err != nil {
			return 0, err
		}

		b.namespaceCountsMu.RLock()
		if count, ok := cache[prefix]; ok {
			b.namespaceCountsMu.RUnlock()
			return count, nil
		}
		b.namespaceCountsMu.RUnlock()
	}
	var keyPrefix []byte
	if len(adjacency) != 0 {
		request := adjacency[0]
		if request.nodeID == "" {
			return 0, nil
		}
		if err := b.ensureOpen(false); err != nil {
			return 0, err
		}
		if request.incoming {
			keyPrefix = b.incomingIndexPrefixString(request.nodeID)
		} else {
			keyPrefix = b.outgoingIndexPrefixString(request.nodeID)
		}
		if keyPrefix == nil {
			return 0, nil
		}
	}
	var count int64
	err := b.withView(func(txn *badger.Txn) error {
		if len(adjacency) == 0 {
			keyPrefix = make([]byte, 0, 1+len(prefix))
			keyPrefix = append(keyPrefix, keyType)
			keyPrefix = append(keyPrefix, []byte(prefix)...)
		}

		it := txn.NewIterator(badgerPrefixIteratorOptions(keyPrefix))
		defer it.Close()
		var cancel bulkReadCancellation
		for it.Rewind(); it.Valid(); it.Next() {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			count++
		}
		return nil
	})
	if len(adjacency) != 0 {
		return count, err
	}
	if err != nil {
		return 0, err
	}
	return count, nil
}

// NodeCountByPrefix counts nodes whose NodeID begins with the provided prefix.
// The prefix refers to the NodeID string prefix (e.g., database namespace "nornic:").
//
// This is an optional fast-path used by NamespacedEngine to provide accurate
// per-database counts without decoding values.
func (b *BadgerEngine) NodeCountByPrefix(ctx context.Context, prefix string) (int64, error) {
	return b.entityCountByPrefix(ctx, prefix, prefixNode)
}

// EdgeCount returns the total number of valid, decodable edges.
// This is consistent with AllEdges() - only counts edges that can be successfully decoded.
func (b *BadgerEngine) EdgeCount(ctx context.Context) (int64, error) {
	// A counter read has no materialization step to cancel, but a canceled
	// request must not be answered with a successful count: it already owns no
	// result, and reporting one would let a canceled statement publish a total.
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := b.pendingNamespaceConflict(""); err != nil {
		return 0, err
	}

	if err := b.totalCountWriteMu.RLockContext(ctx); err != nil {
		return 0, err
	}
	defer b.totalCountWriteMu.RUnlock()
	if err := b.ensureOpen(false); err != nil {
		return 0, err
	}

	count := b.edgeCount.Load()
	// The atomic counter advances when the flusher lands a generation, not
	// at ACK: fold in the buffered delta so the count is read-your-writes
	// (PR #1043 read-overlay parity).
	if b.writeBehind != nil {
		delta, err := b.writeBehind.totalCountDeltaForPrefix(ctx, "", true)
		if err != nil {
			return 0, err
		}
		count += delta
	}
	return count, nil
}

// EdgeCountByPrefix counts edges whose EdgeID begins with the provided prefix.
// The prefix refers to the EdgeID string prefix (e.g., database namespace "nornic:").
func (b *BadgerEngine) EdgeCountByPrefix(ctx context.Context, prefix string) (int64, error) {
	return b.entityCountByPrefix(ctx, prefix, prefixEdge)
}

// GetSchema returns the schema manager.
func (b *BadgerEngine) GetSchema() *SchemaManager {
	// Backwards-compat: callers without an explicit namespace get the default DB schema.
	// Most production callers should use NamespacedEngine which routes correctly.
	return b.GetSchemaForNamespace("nornic")
}

// Close closes the BadgerDB database. It is the engine owner's one stop: the
// first caller stops the producers and seals admission, and every caller,
// first or repeated, joins the same retirement and receives the same outcome.
func (b *BadgerEngine) Close() error {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()
	if !b.work.Closing() {
		b.sealAdmission()
	}
	b.work.BeginStop(b.retire)
	return b.work.JoinStopped()
}

// sealAdmission stops the engine's producers while admission is still open
// (their final writes are admitted work), then seals admission once every
// durable write published. Outcomes go to the owner for every Close caller.
func (b *BadgerEngine) sealAdmission() {
	// Reject new writers first, then wait for every admitted one to finish,
	// so the final drain below meets every acknowledged commit: a listener
	// it delivers that writes again observes ErrStorageClosed instead of
	// being acknowledged into a generation nothing drains.
	b.mu.Lock()
	b.closing = true
	b.mu.Unlock()
	b.writeBarrier.Lock()
	b.writeBarrier.Unlock()
	// Stop the background backfills before taking the write barrier: they
	// write through withUpdate and must not be left waiting on a barrier
	// this goroutine holds while it waits for them to stop.
	b.stopIndexBackfill(startupEdgeBetweenIndex)
	b.stopIndexBackfill(startupLabelIndex)
	b.stopDeleteCleanup()
	b.stopChangeRetention()
	b.stopCountDeltaFoldWorker()

	// Drain acknowledged write-behind commits before tearing down Badger so
	// a shutdown never loses writes that were acknowledged to clients. The
	// drain keeps the engine's own work context without its cancellation:
	// Close seals admission before BeginStop cancels that context, and the
	// final drain must stay the uncancellable waiter that performs the drain
	// instead of depending on a background flusher that may already be gone.
	if b.writeBehind != nil {
		drainErr := b.FlushWriteBehind(context.WithoutCancel(b.work.Context()))
		if drainErr != nil && b.log != nil {
			b.log.Error("write-behind drain on close failed", "subsystem", "storage", "error", drainErr)
		}
		b.work.RecordError("", drainErr)
		b.writeBehind.Close()
		b.writeBehind.releaseTransactionBegins()
	}
	// The suppressions the deletes so far ended are deleted before the store
	// closes (forgetManualSuppression). The read hold is taken through the same
	// engine work context this phase already runs on, so a stopping owner ends
	// the pass instead of leaving it on an unowned root; the error stays visible
	// in the owner's outcomes and the ends are not deleted without the barrier.
	if err := b.writeBarrier.RLockContext(b.work.Context()); err != nil {
		b.work.RecordError("", fmt.Errorf("suppression ends before the write barrier: %w", err))
	} else {
		b.work.RecordError("", b.endSuppressions(&entityWriteContext{ctx: b.work.Context(), engine: b, owner: newEngineWriteLockOwner()}))
		b.writeBarrier.RUnlock()
	}
	// The MVCC lifecycle worker is stopped here for the same reason:
	// StopLifecycle waits for the worker to exit, and the worker must not
	// be parked behind a barrier this goroutine is about to hold. The call
	// Controller injection is part of the unpublished DB construction frame;
	// invoke its one stop outside the engine publication lock.
	b.mu.RLock()
	lifecycle := b.lifecycleController
	b.mu.RUnlock()
	if lifecycle != nil {
		lifecycle.StopLifecycle()
	}

	// Wait for every in-flight durable write (see writeBarrier) so no
	// commit that already reached Badger has its publication tail torn by
	// the release below. Seal before releasing the barrier; later helpers
	// and writers fail before reaching Badger, while listeners can re-enter.
	b.writeBarrier.Lock()
	b.mu.Lock()
	b.work.CloseAdmission()
	b.mu.Unlock()
	// Do not retain the barrier while listeners re-enter storage; the owner
	// keeps state until their notifications' tickets return.
	b.writeBarrier.Unlock()
	// Deliver what is ready but undelivered (a replay queues its events for
	// whoever retired it); each delivery returns its notification's ticket.
	b.drainCommitNotifications()
}

// retire is the owner's dispose: it runs once, after every admitted helper
// and reserved notification returned, so nothing runs against the state it
// releases (#726).
func (b *BadgerEngine) retire() error {
	b.mu.RLock()
	db := b.db
	b.mu.RUnlock()
	// Fold any derived-count deltas the last commits left behind so a clean
	// reopen has no open-time write to perform (PR #1043 item #2).
	countErr := b.foldRemainingCountDeltasOnClose(context.Background(), db)
	b.releasePendingEmbeddingCandidates()
	propertyErr := b.finishPropertyWALOnClose(db)
	b.releaseCompositeOrderGroups()

	b.mu.Lock()
	b.releaseClosedStateLocked()
	b.mu.Unlock()

	if db == nil {
		return errors.Join(countErr, propertyErr)
	}
	return errors.Join(countErr, propertyErr, db.Close())
}

// releaseClosedStateLocked drops large heap graphs that are not needed after
// Close. Test fixtures often keep executor and engine shells reachable until
// process exit; retaining the closed Badger handle behind those shells pins
// in-memory memtable arenas and caches long after the engine is unusable.
//
// b.mu must be held and the engine owner must have sealed admission.
func (b *BadgerEngine) releaseClosedStateLocked() {
	b.acceptedApplications = nil
	b.transitionPending(namespaceDropRelease, "", nil)
	b.db = nil
	// A completed read can still be publishing a cache fill after returning
	// its read lease. Retire every cache under the same generation and lock
	// owners used by restore, so those fills cannot resurrect closed state.
	// Publication takes the durable lock before a typed cache lock as well.
	b.durableCaches.mu.Lock()
	b.invalidateEntityCaches()
	b.InvalidateEdgeTypeCache()
	b.durableCaches.advanceFloorLocked()
	b.durableCaches.clearIndexScopeLocked()
	b.durableCaches.mu.Unlock()
	b.nodeIndexHistory.clear()
	b.namespaceNodeCounts = nil
	b.namespaceEdgeCounts = nil
	b.mvccByNamespaceMu.Lock()
	b.mvccByNamespace = nil
	b.mvccReadVersions = nil
	b.mvccByNamespaceMu.Unlock()
	b.lifecycleController = nil
	b.callbackMu.Lock()
	b.onNodeCreated = nil
	b.onNodeUpdated = nil
	b.onNodeDeleted = nil
	b.onEdgeCreated = nil
	b.onEdgeUpdated = nil
	b.onEdgeDeleted = nil
	b.callbackMu.Unlock()
	b.storageMetrics = nil
	b.mvccMetrics = nil
}

// Sync flushes all data to disk. Settlement can call it after its worker
// exits, so Close joins an admitted Sync and refuses later calls. Sync holds
// no settlement lock that a concurrent Close would wait for.
// Author: NOR-288 lane (Claude), 2026-10-31.
func (b *BadgerEngine) Sync() error {
	if !b.work.Enter() {
		return ErrStorageClosed
	}
	defer b.work.Leave()
	if b.nativeSyncHook != nil {
		b.nativeSyncHook()
	}
	return b.db.Sync()
}

// RunGC runs garbage collection on the BadgerDB value log.
// Should be called periodically for long-running applications.
func (b *BadgerEngine) RunGC() error {
	if !b.work.Enter() {
		return ErrStorageClosed
	}
	defer b.work.Leave()
	return b.db.RunValueLogGC(b.work.Context(), 0.5)
}

// Size returns the approximate size of the database in bytes.
func (b *BadgerEngine) Size() (lsm, vlog int64) {
	if !b.work.Enter() {
		return 0, 0
	}
	defer b.work.Leave()
	return b.db.Size()
}

// EstimateSize returns the approximate key and value bytes under prefix, or
// zero once Close sealed admission.
func (b *BadgerEngine) EstimateSize(prefix []byte) (keys, values uint64) {
	if !b.work.Enter() {
		return 0, 0
	}
	defer b.work.Leave()
	return b.db.EstimateSize(prefix)
}

// FindNodeNeedingEmbedding returns a node that needs embedding.
// The durable prefixPendingEmbed index is authoritative. A derived candidate
// heap avoids reopening/rewinding that range for every claim: Badger's rewind
// and read-ahead revisit deleted marker versions even with a prefix bound.
// After one lazy index load, a live candidate needs only point validation;
// stale candidates are removed once. Each returned node is validated in the
// engine write that cleans the markers before it; cleanup larger than one
// Badger batch commits batch by batch, so it always makes progress. Claim
// serialization remains with the worker. This exported optional-interface
// method carries the worker job context through catalog admission, iteration
// and cleanup preparation. An actual storage error is returned, while no
// eligible candidate is (nil, nil).
func (b *BadgerEngine) FindNodeNeedingEmbedding(ctx context.Context) (*Node, error) {
	return b.findNodeNeedingEmbedding(ctx, nil, nil)
}

// FindEmbeddingCandidate locates work for a subsequent, separately versioned
// input read. The eligibility filter only inspects labels, embedding metadata,
// named vector presence, and the embedding_skipped property.
func FindEmbeddingCandidate(ctx context.Context, engine Engine) (*Node, error) {
	return FindAdmittedEmbeddingCandidate(ctx, engine, nil)
}

// FindAdmittedEmbeddingCandidate is FindEmbeddingCandidate without the databases that
// admits refuses now. Their nodes stay in the pending index. admits is asked with one ID
// of a database for all of them.
func FindAdmittedEmbeddingCandidate(ctx context.Context, engine Engine, admits func(NodeID) bool) (*Node, error) {
	switch e := ConcreteEngine(engine).(type) {
	case *BadgerEngine:
		return e.findNodeNeedingEmbedding(ctx, pendingEmbeddingFields, admits)
	case *MemoryEngine:
		return e.findNodeNeedingEmbedding(ctx, pendingEmbeddingFields, admits)
	case *WALEngine:
		return FindAdmittedEmbeddingCandidate(ctx, e.engine, admits)
	case interface {
		FindAdmittedEmbeddingCandidate(context.Context, func(NodeID) bool) (*Node, error)
	}:
		return e.FindAdmittedEmbeddingCandidate(ctx, admits)
	}
	// These offer one node. If it is not admitted now, they have no other to offer.
	var node *Node
	var err error
	if finder, ok := engine.(interface {
		FindNodeNeedingEmbedding(context.Context) (*Node, error)
	}); ok {
		node, err = finder.FindNodeNeedingEmbedding(ctx)
	} else {
		node, err = FindNodeNeedingEmbedding(ctx, engine)
	}
	if node != nil && admits != nil && !admits(node.ID) {
		return nil, err
	}
	return node, err
}

// RefreshPendingEmbeddings refreshes the pending index of engine and reports a failure.
// An engine that has only RefreshPendingEmbeddingsIndex can't report one. A view of an
// engine passes the call on. An engine without an index is an error, as nothing was looked
// through.
func RefreshPendingEmbeddings(ctx context.Context, engine Engine) (int, error) {
	switch e := ConcreteEngine(engine).(type) {
	case interface {
		RefreshPendingEmbeddings(context.Context) (int, error)
	}:
		return e.RefreshPendingEmbeddings(ctx)
	case *WALEngine:
		return RefreshPendingEmbeddings(ctx, e.engine)
	case interface{ RefreshPendingEmbeddingsIndex() int }:
		return e.RefreshPendingEmbeddingsIndex(), nil
	case EngineUnwrapper:
		if inner := e.GetInnerEngine(); inner != nil && inner != engine {
			return RefreshPendingEmbeddings(ctx, inner)
		}
	}
	return 0, fmt.Errorf("%T has no index of pending embeddings", engine)
}

var pendingEmbeddingFields = map[string]struct{}{"embedding_skipped": {}}

func (b *BadgerEngine) findNodeNeedingEmbedding(ctx context.Context, include map[string]struct{}, admits func(NodeID) bool) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := b.pendingNamespaceConflict(""); err != nil {
		return nil, err
	}

	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}
	p := &b.pendingCandidates
	if err := p.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer p.mu.Unlock()
	p.admits = admits
	defer func() { p.admits = nil }()
	// Hints can be lost: an empty catalog cannot prove an empty durable
	// index. Reconcile at the empty boundary; a previously verified empty
	// snapshot is reusable until storage publishes another commit. Live
	// claims keep their point-read path; worker scheduling owns idle backoff.
	reconciled := len(p.ids) == 0 || !p.loaded || p.generation != b.pendingCandidatesGeneration.Load()
	if err := p.load(ctx, b); err != nil {
		return nil, err
	}
	if len(p.ids) == 0 {
		return nil, nil
	}

	var found *Node
	var unreadable error
	removed := 0

	for len(p.ids) > 0 {
		// Cleanup deletions are committed one Badger batch at a time: a
		// prefix of stale markers larger than one batch must still make
		// durable progress toward the live candidates behind it.
		batchFull := false
		err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
			for len(p.ids) > 0 && !batchFull {
				if err := ctx.Err(); err != nil {
					return err
				}
				nodeID := p.ids[0]
				if admits != nil && !admits(nodeID) {
					p.removeFirst() // its marker stays, and the next load asks again
					continue
				}
				if _, err := txn.Get(pendingEmbedKey(nodeID)); err == badger.ErrKeyNotFound {
					p.removeFirst()
					continue
				} else if err != nil {
					return err
				}
				remove := func() error {
					if err := txn.Delete(pendingEmbedKey(nodeID)); errors.Is(err, badger.ErrTxnTooBig) {
						// Commit the deletions that fit; this marker stays
						// first and is revalidated in the next batch.
						batchFull = true
						return nil
					} else if err != nil {
						return err
					}
					p.removeFirst()
					removed++
					return nil
				}

				// Verify the node in the same transaction for consistency.
				node, err := b.readPendingNode(txn, nil, nodeID, include, nil)
				if err != nil {
					// Its marker stays for the next load, and the nodes behind it go on.
					unreadable = cmp.Or(unreadable, err)
					p.removeFirst()
					continue
				}
				if node == nil {
					if err := remove(); err != nil {
						return err
					}
					continue
				}

				found = node
				break
			}
			return nil
		})

		if err != nil {
			// A failed cleanup commit must not discard still-durable candidates.
			b.InvalidatePendingEmbeddingsIndex()
			return nil, err
		}
		if batchFull {
			continue
		}
		if found != nil || reconciled {
			break
		}
		// The last cached hints were stale. A committed marker whose hint was
		// lost may still exist, so check the durable index before returning nil.
		reconciled = true
		if err := p.load(ctx, b); err != nil {
			return nil, err
		}
	}
	// Log at most once per call (avoid per-entry spam on large stale indexes).
	if removed > 0 {
		b.log.Info("pending embeddings cleanup",
			"subsystem", "embeddings_index",
			"removed_stale", removed,
		)
	}

	if found != nil {
		return found, nil
	}
	return nil, unreadable
}

// MarkNodeEmbedded removes a node from the pending embeddings index.
// Call this after successfully embedding a node.
func (b *BadgerEngine) MarkNodeEmbedded(nodeID NodeID) {
	_ = b.withPublishingUpdate(context.Background(), func(txn *badger.Txn) error {
		return txn.Delete(pendingEmbedKey(nodeID))
	}, nil, func(context.Context) ([]any, error) { return []any{namespaceWriteKey(namespaceForNodeID(nodeID))}, nil }, nil, nil)
}

// AddToPendingEmbeddings adds a node to the pending embeddings index.
// Call this when creating a node that needs embedding.
func (b *BadgerEngine) AddToPendingEmbeddings(nodeID NodeID) {
	err := b.addToPendingEmbeddings(nodeID)
	for budget := newChunkBudget(1); err != nil && budget.retry(err); {
		err = b.addToPendingEmbeddings(nodeID)
	}
	if err != nil {
		b.log.Warn("add to the pending embeddings index failed", "subsystem", "embeddings_index", "node_id", string(nodeID), slog.Any("error", err))
	}
}

func (b *BadgerEngine) addToPendingEmbeddings(nodeID NodeID) error {
	return b.withPublishingUpdate(context.Background(), func(txn *badger.Txn) error {
		item, err := txn.Get(nodeKey(nodeID))
		if err == nil {
			// Explicit requeue only needs the namespace and labels.
			node, err := b.readSelectedNodeBody(txn, item, nodeID, map[string]struct{}{}, nil, nil)
			if err != nil {
				return err
			}
			if !b.embeddingLabelsAllowed(node) {
				return nil
			}
		} else if err != badger.ErrKeyNotFound {
			return err
		}
		maintenancePause(pausePendingMarkers)
		return b.setPendingEmbeddingInTxn(txn, nodeID)
	}, nil, func(context.Context) ([]any, error) { return []any{namespaceWriteKey(namespaceForNodeID(nodeID))}, nil }, nil, nil)
}

// PendingEmbeddingsCount returns the number of nodes waiting for embedding.
// Note: This requires a scan of the pending index, so use sparingly.
func (b *BadgerEngine) PendingEmbeddingsCount() int {
	return b.CountPendingEmbeddingIDs(b.work.Context(), nil)
}

// InvalidatePendingEmbeddingsIndex discards only the derived candidate catalog.
// The durable pending index is unchanged. The generation needs no queue lock,
// including during Restore while new read transactions are held off.
func (b *BadgerEngine) InvalidatePendingEmbeddingsIndex() {
	b.pendingCandidatesGeneration.Add(1)
}

// RefreshPendingEmbeddingsIndex is RefreshPendingEmbeddings for the exported optional
// interface, which has neither a context nor an error: this entry passes its own
// explicit unbounded lifetime, and logs a failure.
func (b *BadgerEngine) RefreshPendingEmbeddingsIndex() int {
	added, err := b.RefreshPendingEmbeddings(context.Background())
	if err != nil {
		b.log.Warn("refresh of the pending embeddings index failed", "subsystem", "embeddings_index", slog.Any("error", err))
	}
	return added
}

// RefreshPendingEmbeddings rebuilds the pending embeddings index: it adds the marker of
// every node that needs an embedding and has none, and removes the markers of nodes that
// no longer exist or need none. Use this on startup, after bulk imports, or when a
// database is switched on. It returns how many markers it has added. After an error some
// may still be missing.
//
// It runs beside writes. So it looks for the wrong markers in a read-only snapshot, and
// corrects them in transactions that read these nodes only: a write to any other node
// can't conflict with them.
func (b *BadgerEngine) RefreshPendingEmbeddings(ctx context.Context) (int, error) {
	b.InvalidatePendingEmbeddingsIndex()
	wrong, unreadable := b.wrongPendingMarkers(ctx)
	if unreadable != nil && !errors.Is(unreadable, ErrPendingNodeUnreadable) {
		return 0, unreadable
	}
	added, removed, err := b.correctPendingMarkers(ctx, wrong)
	if added > 0 || removed > 0 {
		b.log.Info("pending embeddings index refreshed",
			"subsystem", "embeddings_index",
			"added", added,
			"removed_stale", removed,
		)
	}
	return added, cmp.Or(err, unreadable)
}

// wrongPendingMarkers returns the nodes whose marker is missing or stale in one snapshot.
// With ErrPendingNodeUnreadable it has looked at all others.
func (b *BadgerEngine) wrongPendingMarkers(ctx context.Context) ([]NodeID, error) {
	var wrong []NodeID
	var unreadable error
	err := b.withView(func(txn *badger.Txn) error {
		tokens := projectedTokenResolver{b: b, txn: txn}
		scan := func(prefix byte, isWrong func(item *badger.Item, id NodeID) (bool, error)) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{prefix}))
			defer it.Close()
			for it.Rewind(); it.Valid(); it.Next() {
				if err := ctx.Err(); err != nil {
					return err
				}
				key := it.Item().Key()
				if len(key) <= 1 {
					continue
				}
				id := NodeID(key[1:])
				if found, err := isWrong(it.Item(), id); errors.Is(err, ErrPendingNodeUnreadable) {
					unreadable = cmp.Or(unreadable, err)
				} else if err != nil {
					return err
				} else if found {
					wrong = append(wrong, id)
				}
			}
			return ctx.Err()
		}
		if err := scan(prefixPendingEmbed, func(_ *badger.Item, id NodeID) (bool, error) {
			node, err := b.readPendingNode(txn, nil, id, pendingEmbeddingFields, &tokens)
			return node == nil && err == nil, err
		}); err != nil {
			return err
		}
		return scan(prefixNode, func(item *badger.Item, id NodeID) (bool, error) {
			if node, err := b.readPendingNode(txn, item, id, pendingEmbeddingFields, &tokens); err != nil || node == nil {
				return false, err
			}
			_, err := txn.Get(pendingEmbedKey(id))
			if errors.Is(err, badger.ErrKeyNotFound) {
				return true, nil
			}
			return false, err
		})
	})
	return wrong, cmp.Or(err, unreadable)
}

// ErrPendingNodeUnreadable: a node that may wait for an embedding can't be read now. Its
// place in the pending index stays as it is, and it is read again later.
var ErrPendingNodeUnreadable = errors.New("a node that may need an embedding can't be read")

// readPendingNode returns a stored node if it belongs in the pending index (AdmitsEmbedding),
// and nil if it does not. A node that is gone does not belong there, nor one whose record
// does not decode, as nothing could ever embed it. If it can't be read now, that says
// nothing about the node: ErrPendingNodeUnreadable. item is its body if the caller has it.
// Where the whole database is not embedded, no node is read.
func (b *BadgerEngine) readPendingNode(txn *badger.Txn, item *badger.Item, id NodeID, include map[string]struct{}, tokens *projectedTokenResolver) (node *Node, err error) {
	if !b.embeddingsEnabled.Load() || b.AdmitsEmbedding(namespaceForNodeID(id), nil) != EmbeddingAdmitted {
		return nil, nil
	}
	if item == nil {
		if item, err = txn.Get(nodeKey(id)); errors.Is(err, badger.ErrKeyNotFound) {
			return nil, nil
		}
	}
	if err == nil {
		node, err = b.readSelectedEmbeddingState(txn, item, id, include, nil, tokens)
	}
	var undecodable *storedBodyDecodeError
	switch {
	case errors.As(err, &undecodable), errors.Is(err, ErrInvalidData):
		b.log.Debug("a node is not embedded, because its record does not decode",
			"subsystem", "embeddings_index", "node_id", string(id), slog.Any("error", err))
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("%w: %s: %w", ErrPendingNodeUnreadable, id, err)
	case !b.shouldIndexPendingEmbed(node):
		return nil, nil
	}
	return node, nil
}

// pendingMarkerChunk bounds the markers that one transaction of a refresh corrects.
const pendingMarkerChunk = 1000

// correctPendingMarkers adds or removes the marker of each node, as the node needs it
// when the transaction reads it.
func (b *BadgerEngine) correctPendingMarkers(ctx context.Context, ids []NodeID) (added, removed int, err error) {
	var unreadable error
	for budget := newChunkBudget(pendingMarkerChunk); len(ids) > 0; {
		if err := ctx.Err(); err != nil {
			return added, removed, err
		}
		budget.size = min(budget.size, len(ids))
		chunk := ids[:budget.size]
		var adds, removes int
		err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
			tokens := projectedTokenResolver{b: b, txn: txn}
			for _, id := range chunk {
				_, err := txn.Get(pendingEmbedKey(id))
				if err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
					return err
				}
				marked := err == nil
				node, err := b.readPendingNode(txn, nil, id, pendingEmbeddingFields, &tokens)
				if errors.Is(err, ErrPendingNodeUnreadable) {
					unreadable = cmp.Or(unreadable, err)
					continue
				}
				if err != nil {
					return err
				}
				needed := node != nil
				switch {
				case needed && !marked:
					adds++
					err = b.setPendingEmbeddingInTxn(txn, id)
				case marked && !needed:
					removes++
					err = txn.Delete(pendingEmbedKey(id))
				}
				if err != nil {
					return err
				}
			}
			maintenancePause(pausePendingMarkers)
			return nil
		})
		if err != nil {
			if budget.retry(err) {
				continue
			}
			return added, removed, err
		}
		budget.next()
		ids = ids[len(chunk):]
		added, removed = added+adds, removed+removes
	}
	return added, removed, unreadable
}

// IterateNodes iterates through all nodes one at a time without loading all into memory.
// The callback returns true to continue, false to stop.
func (b *BadgerEngine) IterateNodes(fn func(*Node) bool) error {
	return b.StreamNodesWithOptions(context.Background(), StreamNodesOptions{WithEmbeddings: true}, func(n *Node) error {
		if !fn(n) {
			return ErrIterationStopped
		}
		return nil
	})
}

// StreamNodesOptions controls a streaming node scan. The five legacy stream
// variants (StreamNodes, StreamNodesWithoutEmbeddings, StreamNodesByPrefix,
// StreamNodesByPrefixProjected, StreamNodesByPrefixWithoutEmbeddings) are thin
// wrappers over StreamNodesWithOptions; consolidating their ~620 duplicated
// lines across four engines into one kernel per engine (HARD_CONVERGENCE.md
// item 4) means future scan fixes land in one place.
type StreamNodesOptions struct {
	// Label is an optional index hint. Callers still check label membership.
	Label string
	// Unordered allows a reduction over a projected label to consume rows
	// in physical order. Leave false for LIMIT, pagination and row results.
	Unordered bool
	// OrderedPrefixDone optionally ends just the ascending ID portion of a
	// scan after a callback. Unordered sources can ignore the hint. Buffered
	// rows still participate, so callers must merge them into their page.
	OrderedPrefixDone func() bool
	// QueryNodes settles embedding metadata without loading stored vectors,
	// as QueryNodeReader does. It applies to whole-node reads without
	// WithEmbeddings; resident vectors may be shared, never copied.
	QueryNodes bool
	// PropertyKeysOnly allows a metadata query to omit property values when
	// only their names, labels and node identity are observed. Engines may
	// still deliver the complete image.
	PropertyKeysOnly bool
	// IDsOnly allows a scan to deliver nodes that have nothing but their ID, for a
	// caller that asks which nodes are stored. No body is read for it then, so one
	// that cannot be decoded does not end the scan. Engines may still deliver the
	// complete image, and do when another option needs the body.
	IDsOnly bool
	// Prefix limits the scan to IDs starting with this string ("" scans all).
	Prefix string
	// Projection, when non-nil, decodes only these properties.
	Projection []string
	// WithEmbeddings loads separately stored chunk vectors.
	WithEmbeddings bool
	// ApplyDecayFilter drops nodes failing decay scoring, including label scans.
	ApplyDecayFilter bool
	// StripEmbeddings removes inline/legacy embedding payloads from results.
	StripEmbeddings bool
	// PropertyFilter, with a Projection, lets the engine skip a node whose
	// projected properties it rejects before decoding the rest of the node
	// (#824). It is a hint: an engine may ignore it, and pending writes are
	// not filtered, so the caller still tests every node it receives.
	PropertyFilter func(properties map[string]interface{}) bool
	// ParallelPropertyFilter permits concurrent speculative calls to a pure
	// property predicate. Delivery and failures remain in candidate order.
	ParallelPropertyFilter bool
	// ObservePredicateRejection reports a candidate read and rejected by
	// PropertyFilter or PropertyStringEquals. The labels are borrowed and
	// read-only. The callback must support concurrency when
	// ParallelPropertyFilter is enabled.
	ObservePredicateRejection func(labels []string)
	// LabelPropertyFilter is a policy-aware predicate over labels and
	// selected properties. Both inputs are borrowed until the call returns.
	LabelPropertyFilter func(*Node, map[string]any) bool
	// CandidateIDs limits a native filtered read to this ordered selection.
	// A nil list uses the ordinary label or prefix scan.
	CandidateIDs []NodeID
	filterDB     *managedBadgerDB
	// PropertyFilterProjection names the properties PropertyFilter reads, so an
	// engine can settle the filter before it decodes the requested output.
	// Projection independently defines the output of the scan, including
	// whole nodes when nil. Like PropertyFilter, the engine may ignore the
	// hint and the caller still tests every node it receives.
	PropertyFilterProjection []string
	// PropertyStringEquals, for projected properties, lets the engine skip a
	// node whose stored value of a property is not that string by comparing
	// the stored bytes, without decoding the node (#857). A stored string
	// equals a Cypher string exactly when its bytes do, and a value of any
	// other type never equals a string. Like PropertyFilter it is a hint.
	PropertyStringEquals map[string]string
}

// idsOnly reports whether the scan can go without the bodies.
func (opts StreamNodesOptions) idsOnly() bool {
	return opts.IDsOnly && !opts.ApplyDecayFilter && !opts.scanDecodesFilter()
}

func (opts StreamNodesOptions) unorderedProjection() bool {
	return opts.Unordered && opts.Projection != nil && !opts.WithEmbeddings && !opts.QueryNodes && !opts.scanDecodesFilter()
}

// fullNodeStreamOptions is the one read policy of a full node stream a
// consumer sees: StreamNodes, StreamNodeChunks and StreamNodesByPrefix, on the
// engine and on every wrapper. It reads complete bodies with their stored
// vectors and applies the visibility layer, as a visible read does. A stored
// read of every node, hidden ones included, sets its own options
// (StreamStoredNodes).
func fullNodeStreamOptions(prefix string) StreamNodesOptions {
	return StreamNodesOptions{Prefix: prefix, WithEmbeddings: true, ApplyDecayFilter: true}
}

// StreamNodesWithOptions iterates nodes one at a time without materializing
// them, honoring prefix scoping, property projection, embedding and decay
// options. Full scans use value prefetching; prefix scans use key-only seeks.
func (b *BadgerEngine) StreamNodesWithOptions(ctx context.Context, opts StreamNodesOptions, fn func(node *Node) error) error {
	if fn == nil {
		return ErrInvalidData
	}
	if err := b.ensureOpen(false); err != nil {
		return err
	}
	if opts.CandidateIDs != nil {
		if !opts.scanDecodesFilter() {
			return ErrNotImplemented
		}
		read := newNodeSelectionRead(b, NodeSelection{IDs: opts.CandidateIDs}, nil)
		read.visibility = opts.readVisibility()
		read.filtered = func(txn *badger.Txn) error {
			return b.streamFilteredCandidates(ctx, read.db, txn, opts, idCandidates(read.ids), read.buffered, fn)
		}
		err := b.readNodeSelectionView(ctx, read)
		if err == ErrIterationStopped {
			return nil
		}
		return err
	}
	// A property filter does not disqualify the label route: the scoped label
	// owner decodes each candidate through the scan's own decoder and settles the
	// filter before it materializes the node (#1682), so this route keeps its
	// label index and skips another label's bodies as well. Nor does a
	// projection: the decoder decodes it, and a filtered scan of a label that
	// returns one property reads the label's nodes, not every node in scope.
	if opts.Label != "" && (opts.scanDecodesFilter() || opts.unorderedProjection() || (opts.Projection == nil && opts.QueryNodes && !opts.WithEmbeddings)) {
		visit := func(node *Node) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if opts.StripEmbeddings {
				node = copyNodeForStrippedRead(node, opts.Projection)
			}
			return fn(node)
		}
		err := b.streamNodesByLabelProjectedInScope(ctx, opts.Prefix, opts.Label, opts.Projection, opts.readVisibility(), visit, opts)
		if err == ErrIterationStopped {
			return nil
		}
		return err
	}
	// Write-behind overlay: acknowledged-but-unflushed nodes shadow
	// committed rows for their IDs and are visited after the scan. The capture
	// runs inside the read view, so the overlay and the committed rows are one
	// point; the scan body that merges them is shared with the pinned stored
	// snapshot.
	overlay := &capturedNodes{}
	var captureErr error
	capture := func(w *WriteBehindBuffer) {
		if err := overlay.capture(ctx, b, w, opts.readVisibility(), opts.Prefix); err != nil {
			captureErr = err
		}
	}
	view, err := b.captureReadView(ctx, capture, readViewOptions{scope: opts.Prefix, scopeKind: readPrefixScope})
	if err != nil {
		return err
	}
	if captureErr != nil {
		view.Close() // the canceled capture retires the scan
		return captureErr
	}
	return b.streamNodesWithOptionsAtView(ctx, view.readAndClose, overlay, opts, nodeBodyCacheAdmit, fn)
}

// streamNodesWithOptionsAtView is the one capture+merge body of an
// options-driven node scan: the committed rows of one read view, with the
// write-behind nodes captured at that same point shadowing their committed rows
// and visited after the scan. StreamNodesWithOptions reads the engine's current
// point; the pinned stored snapshot source reads its own, with the same options,
// projection and hydration. overlay is the capture taken with this view.
// admission is the scan's body cache admission: every caller admits, except the
// whole-population pinned stored snapshot source.
func (b *BadgerEngine) streamNodesWithOptionsAtView(ctx context.Context, read scanRead, overlay *capturedNodes, opts StreamNodesOptions, admission nodeBodyCacheAdmission, fn func(*Node) error) error {
	inScope := func(id NodeID) bool {
		return opts.Prefix == "" || strings.HasPrefix(string(id), opts.Prefix)
	}
	// streamNodesWithOptionsInTxn already applies the projection, decay and
	// strip filters; this wrapper only shadows rows the overlay replaces.
	stopped := false
	emit := func(node *Node) error {
		if node == nil {
			return nil
		}
		if len(overlay.touched) > 0 && overlay.touched[node.ID] {
			return nil // the write-behind overlay shadows this committed row
		}
		err := fn(node)
		if err == ErrIterationStopped {
			stopped = true
		} else if err == nil && opts.OrderedPrefixDone != nil && !opts.Unordered && !opts.scanDecodesFilter() && opts.OrderedPrefixDone() {
			// Only the primary-key iterator is ordered. Leave stopped false
			// so earlier IDs in the captured overlay still reach the caller.
			return ErrIterationStopped
		}
		return err
	}
	err := read(ctx, func(txn *badger.Txn) error {
		return b.streamNodesWithOptionsInTxn(ctx, txn, opts, admission, emit)
	})
	if err != nil {
		return err
	}
	if stopped {
		return nil
	}
	for _, node := range overlay.nodes {
		if !inScope(node.ID) {
			continue
		}
		projected := opts.copyResidentNode(node)
		if err := fn(projected); err != nil {
			if err == ErrIterationStopped {
				return nil
			}
			return err
		}
	}
	return nil
}

// streamNodesWithOptionsInTxn is StreamNodesWithOptions over one read
// transaction: the engine's current view, or a transaction's pinned physical
// snapshot (BadgerTransaction.StreamNodesWithOptions, #824). ErrIterationStopped
// from fn ends the scan and is not returned.
//
// A filtered scan that names a label reads that label's nodes when the label
// is on less than half of the scope's nodes (labelCoversScope), and every
// node record in scope otherwise. The label's nodes come from the one reader
// of label index candidates (newLabelIndexReader) in this same transaction,
// and each is read by the same reader as in the pass over every record
// (readStreamNodeItem), so its row is the same row; no cache is read or
// filled. A transaction's filtered scan of a label, which comes through here,
// therefore reads the label and not every node in scope (NOR-407). With
// decay tombstones in play the pass over every record is kept: it shows a
// node whose label entry a tombstone hides.
func (b *BadgerEngine) streamNodesWithOptionsInTxn(ctx context.Context, txn *badger.Txn, opts StreamNodesOptions, admission nodeBodyCacheAdmission, fn func(node *Node) error) error {
	nowNanos := DecayScoringTime()
	// A projected or filtered scan decodes through one scan-scoped decoder
	// (#857). It resolves each stored property token through this read
	// snapshot, so the names it selects are the ones the bodies were written
	// with, and it applies the property filter before a node is materialized.
	var projected *projectedNodeDecoder
	if opts.scanDecodesFilter() || (!opts.WithEmbeddings && (opts.Projection != nil || (opts.StripEmbeddings && !opts.QueryNodes))) {
		projected = newProjectedNodeDecoder(b, txn, opts)
	}
	// A single prefix check in the same snapshot proves that no sidecar or
	// chunk exists for any node in this scan. Avoid one missing-key lookup per
	// node when a database (or scoped prefix) has no embedding records. The
	// proof comes from its one owner, which the pinned point-read route also
	// asks for its own snapshot.
	embeddingRecordsAbsent := false
	if opts.WithEmbeddings && projected == nil {
		absent, err := embeddingRecordsAbsentAt(ctx, txn, opts.Prefix)
		if err != nil {
			return err
		}
		embeddingRecordsAbsent = absent
	}

	visit := func(txn *badger.Txn, item *badger.Item) error {
		node, err := b.readStreamNodeItem(ctx, txn, item, opts, admission, projected, nowNanos, embeddingRecordsAbsent)
		if err != nil {
			// A record this scan cannot decode fails the scan: skipping it would
			// return the rest of the population as if it were all of it.
			return storedNodeScanError(ctx, NodeID(item.Key()[1:]), err)
		}
		if node == nil {
			return nil // the scan's decoder rejected this node
		}
		if err := fn(node); err != nil {
			if err == ErrIterationStopped {
				return ErrIterationStopped
			}
			return err
		}
		return nil
	}

	if opts.Label != "" && (opts.scanDecodesFilter() || opts.unorderedProjection()) && !b.checksIndexTombstones(opts.readVisibility()) {
		// Failed count hints read the label, as the engine's label scan does.
		covers, _, err := b.labelCoversScope(ctx, opts.Prefix, opts.Label)
		if err != nil {
			return err
		}
		if !covers {
			labelled, err := b.newLabelIndexReader(ctx, txn, opts.Prefix, opts.Label, "", opts.readVisibility(), false)
			if err != nil {
				return err
			}
			defer labelled.Close()
			if opts.ParallelPropertyFilter && opts.filterDB != nil {
				err := b.streamFilteredLabel(ctx, txn, opts, labelled, fn)
				if err == ErrIterationStopped {
					return nil
				}
				return err
			}
			for labelled.Next() {
				item, err := txn.Get(nodeKey(labelled.NodeID()))
				if errors.Is(err, badger.ErrKeyNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				if err := visit(txn, item); err != nil {
					if err == ErrIterationStopped {
						return nil // Normal stop
					}
					return err
				}
			}
			return labelled.Err()
		}
	}

	if opts.ParallelPropertyFilter && opts.filterDB != nil && opts.scanDecodesFilter() {
		prefix := nodeKey(NodeID(opts.Prefix))
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		it.Seek(prefix)
		err := b.streamFilteredCandidates(ctx, opts.filterDB, txn, opts, func() (NodeID, bool) {
			if !it.ValidForPrefix(prefix) {
				return "", false
			}
			id := NodeID(it.Item().Key()[1:])
			it.Next()
			return id, true
		}, nil, fn)
		if err == ErrIterationStopped {
			return nil
		}
		return err
	}
	if opts.Prefix == "" {
		it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{prefixNode}))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := visit(txn, it.Item()); err != nil {
				if err == ErrIterationStopped {
					return nil // Normal stop
				}
				return err
			}
		}
		return nil
	}
	seekPrefix := append([]byte{prefixNode}, []byte(opts.Prefix)...)
	it := txn.NewIterator(badgerPrefixIteratorOptions(seekPrefix))
	defer it.Close()
	for it.Seek(seekPrefix); it.ValidForPrefix(seekPrefix); it.Next() {
		if err := visit(txn, it.Item()); err != nil {
			if err == ErrIterationStopped {
				return nil // Normal stop
			}
			return err
		}
	}
	return nil
}

// readStreamNodeItem is the one native node hydration, visibility and projection
// policy. The streaming scan applies it to every committed row, and captured
// output materialization applies the same reader to the row it selects, so an
// emitted entity image is the one the native scan would emit. A nil node with no
// error is a row the decoder rejected; a decode failure is returned to the
// caller, which fails its read rather than publishing a partial population.
// admission is the scan's body cache admission, independent of the hydration the
// row asks for.
func (b *BadgerEngine) readStreamNodeItem(ctx context.Context, txn *badger.Txn, item *badger.Item, opts StreamNodesOptions, admission nodeBodyCacheAdmission, projected *projectedNodeDecoder, nowNanos int64, embeddingRecordsAbsent bool) (*Node, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	if opts.idsOnly() {
		return &Node{ID: NodeID(item.Key()[1:])}, nil
	}
	var node *Node
	var err error
	if opts.QueryNodes && opts.Projection == nil && !opts.WithEmbeddings && !opts.scanDecodesFilter() {
		node, err = b.readNodeItemInTxn(txn, item, NodeID(item.Key()[1:]), nodeItemQueryMetadata, admission, false, nil)
	} else if opts.WithEmbeddings && projected == nil && len(item.Key()) > 1 {
		// Reuse the version-keyed body cache through the same snapshot owner
		// as point reads. Unlike the current-value cache, it never requires
		// replaying a user callback when concurrent writes advance the view.
		node, err = b.readNodeItemInTxn(txn, item, NodeID(item.Key()[1:]), nodeItemFullEmbeddings, admission, embeddingRecordsAbsent, nil)
	} else {
		usedPhysical := false
		if projected != nil {
			node, usedPhysical, err = projected.decodePhysicalItem(item)
		}
		if !usedPhysical && err == nil {
			err = item.Value(func(val []byte) error {
				key := item.Key()
				if len(key) <= 1 {
					return nil
				}
				if projected != nil {
					var decodeErr error
					node, decodeErr = projected.decode(key, val)
					return decodeErr
				}
				nodeID := NodeID(key[1:])
				var decodeErr error
				if opts.WithEmbeddings {
					node, decodeErr = b.decodeNodeWithEmbeddings(txn, val, nodeID)
				} else {
					node, decodeErr = b.decodeNodeProjected(txn, namespaceForNodeID(nodeID), val, nil)
				}
				return decodeErr
			})
		}
	}
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nil, nil
	}
	if opts.ApplyDecayFilter {
		hidden, err := b.filterProjectedNodeByDecay(txn, visibleRead, node, projected != nil && opts.Projection != nil, nowNanos)
		if hidden || err != nil {
			return nil, err
		}
	}
	if opts.StripEmbeddings {
		node = copyNodeForStrippedRead(node, opts.Projection)
	}
	return node, nil
}

// StreamNodes implements StreamingEngine.StreamNodes for memory-efficient iteration.
// Iterates through all nodes one at a time without loading all into memory.
func (b *BadgerEngine) StreamNodes(ctx context.Context, fn func(node *Node) error) error {
	return b.StreamNodesWithOptions(ctx, fullNodeStreamOptions(""), fn)
}

// StreamNodesWithoutEmbeddings iterates complete node records without reading
// the separate vector keyspace. User properties are retained for snapshots.
func (b *BadgerEngine) StreamNodesWithoutEmbeddings(ctx context.Context, fn func(node *Node) error) error {
	return b.StreamNodesWithOptions(ctx, StreamNodesOptions{}, fn)
}

// StreamNodesByPrefix streams nodes whose IDs start with prefix.
// This is significantly faster than full StreamNodes + callback filtering when
// tenants/databases share a physical store.
func (b *BadgerEngine) StreamNodesByPrefix(ctx context.Context, prefix string, fn func(node *Node) error) error {
	return b.StreamNodesWithOptions(ctx, fullNodeStreamOptions(prefix), fn)
}

// StreamNodesByPrefixProjected streams nodes whose IDs start with prefix while
// decoding only the requested user properties. It preserves StreamNodesByPrefix
// semantics: nil properties reads full nodes, and ErrIterationStopped ends the
// scan successfully.
func (b *BadgerEngine) StreamNodesByPrefixProjected(ctx context.Context, prefix string, properties []string, fn func(node *Node) error) error {
	if properties == nil {
		return b.StreamNodesByPrefix(ctx, prefix, fn)
	}
	return b.StreamNodesWithOptions(ctx, StreamNodesOptions{Prefix: prefix, Projection: properties}, fn)
}

// StreamNodesByPrefixWithoutEmbeddings streams node metadata without loading
// separate or legacy inline vector payloads.
func (b *BadgerEngine) StreamNodesByPrefixWithoutEmbeddings(ctx context.Context, prefix string, fn func(node *Node) error) error {
	return b.StreamNodesWithOptions(ctx, StreamNodesOptions{Prefix: prefix, Projection: []string{}, StripEmbeddings: true}, fn)
}

// StreamEdges implements StreamingEngine.StreamEdges for memory-efficient iteration.
// Iterates through all edges one at a time without loading all into memory.
func (b *BadgerEngine) StreamEdges(ctx context.Context, fn func(edge *Edge) error) error {
	if err := b.ensureOpen(false); err != nil {
		return err
	}
	// Write-behind overlay: acknowledged-but-unflushed edges shadow
	// committed rows for their IDs and are visited after the scan.
	var overlay []*Edge
	var touched map[EdgeID]bool
	var captureErr error
	capture := func(w *WriteBehindBuffer) {
		pendingEdges, err := b.readBufferedEntities(ctx, w, visibleRead, bufferedEntityRead{kind: bufferedEdges})
		if err != nil {
			captureErr = err
			return
		}
		overlay, touched = pendingEdges.edges, pendingEdges.edgesTouched
	}
	nowNanos := DecayScoringTime()
	stopped := false
	emit := func(edge *Edge) error {
		if edge == nil {
			return nil
		}
		if b.filterEntityByDecay(visibleRead, edge, nowNanos) {
			return nil
		}
		err := fn(edge)
		if err == ErrIterationStopped {
			stopped = true
		}
		return err
	}
	err := b.withReadView(ctx, capture, func(txn *badger.Txn) error {
		if captureErr != nil {
			return captureErr // the canceled capture retires the scan
		}
		prefix := []byte{prefixEdge}
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			// Check context cancellation
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			item := it.Item()
			if len(touched) != 0 {
				key := item.Key()
				if len(key) > 1 && touched[EdgeID(key[1:])] {
					continue // the acknowledged overlay owns this row, before hydration
				}
			}
			edge, err := b.readStreamEdgeItem(txn, item)
			if err != nil {
				return err
			}
			if err := emit(edge); err != nil {
				if err == ErrIterationStopped {
					return nil // Normal stop
				}
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if stopped {
		return nil
	}
	for _, edge := range overlay {
		if err := fn(copyEdge(edge)); err != nil {
			if err == ErrIterationStopped {
				return nil
			}
			return err
		}
	}
	return nil
}

// StreamNodeChunks implements StreamingEngine.StreamNodeChunks for batch
// processing. It batches the node stream, so a chunk holds exactly the nodes
// StreamNodes publishes: the same bodies, vectors and visibility.
func (b *BadgerEngine) StreamNodeChunks(ctx context.Context, chunkSize int, fn func(nodes []*Node) error) error {
	if chunkSize <= 0 {
		chunkSize = 1000
	}
	chunk := make([]*Node, 0, chunkSize)
	stopped := false
	err := b.StreamNodes(ctx, func(node *Node) error {
		chunk = append(chunk, node)
		if len(chunk) < chunkSize {
			return nil
		}
		err := fn(chunk)
		chunk = chunk[:0]
		stopped = err == ErrIterationStopped
		return err
	})
	if err != nil || stopped {
		return err
	}
	if len(chunk) > 0 {
		if err := fn(chunk); err != ErrIterationStopped {
			return err
		}
	}
	return nil
}

// ============================================================================
// Utility functions for compatibility
// ============================================================================

// HasPrefix checks if a byte slice has the given prefix.
func hasPrefix(s, prefix []byte) bool {
	return len(s) >= len(prefix) && bytes.Equal(s[:len(prefix)], prefix)
}

// ClearAllEmbeddings removes embeddings from all nodes, allowing them to be regenerated.
// Returns the number of nodes that had their embeddings cleared.
// See ClearAllEmbeddingsForPrefix for the per-node, non-atomic progress this
// count reports and for the partial-count error.
func (b *BadgerEngine) ClearAllEmbeddings() (int, error) {
	return b.ClearAllEmbeddingsForPrefix("")
}

// ClearAllEmbeddingsForPrefix removes embeddings from nodes whose IDs start with the given prefix.
// This is used to clear embeddings for a single logical database namespace (e.g., "nornic:").
//
// If idPrefix is empty, clears embeddings for all nodes.
//
// The reset is per node and not atomic. It first scans every in-scope node
// record and collects the key IDs of the nodes that currently carry an
// embedding, then clears each one through the native transaction mutation owner,
// which is also the single owner of the node's pending-embedding marker. A
// successful call reports the number of selected nodes reset successfully,
// and leaves each queued for regeneration by its own update. A body the scan cannot decode, or that does not belong to the key it
// was found under, fails the scan with ErrInvalidData before anything is
// written. A node the reset cannot read or write stops the reset and returns
// the number already cleared together with the error, so a partial reset is
// never reported as a clean one. Concurrent disappearance is a read failure,
// not a completed reset.
func (b *BadgerEngine) ClearAllEmbeddingsForPrefix(idPrefix string) (int, error) {
	return b.clearEmbeddingsForPrefix(idPrefix, nil)
}

// clearEmbeddingsForPrefix is ClearAllEmbeddingsForPrefix. journal, when set,
// is called with each selected node's ID and, once that node's write authority
// is held, the function that stages its removal in the same transaction; the
// journal wrapper records the removal there
// (WALEngine.ClearAllEmbeddingsForPrefix), so the record and the removal it
// describes share the node's accepted-write order. An error from journal stops
// the reset like a failed read or write of the node.
func (b *BadgerEngine) clearEmbeddingsForPrefix(idPrefix string, journal func(id NodeID, clear func() error) error) (int, error) {
	if err := b.ensureOpen(false); err != nil {
		return 0, err
	}
	ctx := context.Background()
	// Selection reads physical records, so first make every earlier acknowledged
	// generation visible there. Replay errors must stop the reset before writes.
	if err := b.FlushWriteBehind(ctx); err != nil {
		return 0, fmt.Errorf("clear embeddings: drain acknowledged writes: %w", err)
	}

	// Collect first and write later: the scan reads every in-scope body before
	// the reset changes any of them, so an unreadable or misattributed record
	// cannot leave a half-cleared namespace behind.
	var nodeIDs []NodeID
	err := b.withView(func(txn *badger.Txn) error {
		keyPrefix := nodeKey(NodeID(idPrefix))
		it := txn.NewIterator(badgerPrefixIteratorOptions(keyPrefix))
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.Key()
			// The iterator scopes acquisition to the requested namespace. A bare
			// node key is invalid when the unscoped reset encounters it.
			if len(key) <= 1 {
				return fmt.Errorf("clear embeddings: node record key %q has no ID: %w", key, ErrInvalidData)
			}
			nodeID := NodeID(key[1:])
			err := item.Value(func(val []byte) error {
				node, decodeErr := b.decodeNodeWithEmbeddings(txn, val, nodeID)
				if decodeErr != nil {
					return fmt.Errorf("clear embeddings: decoding node %q: %v: %w", nodeID, decodeErr, ErrInvalidData)
				}
				// The body names the node whose vectors it holds. Clearing
				// through a key whose body belongs to another node would write
				// one node's image over another's.
				if node.ID != nodeID {
					return fmt.Errorf("clear embeddings: node %q decodes as %q: %w", nodeID, node.ID, ErrInvalidData)
				}
				if len(node.ChunkEmbeddings) > 0 && len(node.ChunkEmbeddings[0]) > 0 {
					nodeIDs = append(nodeIDs, nodeID)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("error scanning nodes: %w", err)
	}

	// Hold each node's existing write authority from its reset record through
	// removal. Otherwise a client update can commit between those steps and
	// recovery restores vectors the live store cleared. LockNodeForWrite uses
	// the latest committed image after a competing write, avoiding stale-body
	// replacement. Hidden nodes participate, and only one node is held at a
	// time; ordinary writes retain the same lock order. The canonical update
	// also publishes the node's pending-embedding marker.
	cleared := 0
	for _, id := range nodeIDs {
		_, err := b.inMutationTransaction(ctx, string(id), true, func(tx *BadgerTransaction) error {
			node, err := tx.LockNodeForWrite(ctx, id)
			if err != nil {
				return err
			}
			if node == nil {
				if node, err = tx.GetStoredNode(ctx, id); err != nil {
					return err
				}
			}
			before := *node
			clear := func() error {
				after := *node
				after.ChunkEmbeddings = nil
				// A projected read uses chunk_count to represent vectors stored
				// beside the body. Remove only fields that describe the deleted
				// managed chunks; preserve source and unrelated metadata.
				after.EmbedMeta = maps.Clone(node.EmbedMeta)
				for _, key := range [...]string{"chunk_count", "has_chunks", "has_embedding", "embedding_model", "embedding_dimensions", "embedded_at", "chunk_spans", "chunk_texts"} {
					delete(after.EmbedMeta, key)
				}
				return tx.UpdateGraphNode(ctx, NodeUpdateRequest{Before: &before, After: &after, Policy: StoredNodeImages})
			}
			if journal != nil {
				return journal(id, clear)
			}
			return clear()
		})
		if err != nil {
			return cleared, fmt.Errorf("clear embeddings: node %q after clearing %d of %d nodes: %w", id, cleared, len(nodeIDs), err)
		}
		cleared++
	}

	b.log.Info("cleared embeddings",
		"subsystem", "embeddings_index",
		"cleared", cleared,
	)
	return cleared, nil
}

// entityCountByPrefix keeps namespace-cache and committed-buffer visibility in
// one owner; total-count synchronization precedes lifecycle admission as before.
func (b *BadgerEngine) entityCountByPrefix(ctx context.Context, prefix string, keyType byte) (int64, error) {
	if err := b.totalCountWriteMu.RLockContext(ctx); err != nil {
		return 0, err
	}
	defer b.totalCountWriteMu.RUnlock()
	if err := b.ensureOpen(false); err != nil {
		return 0, err
	}
	cache := b.namespaceNodeCounts
	if keyType == prefixEdge {
		cache = b.namespaceEdgeCounts
	}
	count, err := b.countByPrefix(ctx, prefix, keyType, cache)
	if err != nil {
		return 0, err
	}
	if b.writeBehind != nil {
		delta, err := b.writeBehind.totalCountDeltaForPrefix(ctx, prefix, keyType == prefixEdge)
		if err != nil {
			return 0, err
		}
		count += delta
	}
	return count, nil
}

// readStreamEdgeItem is the one native relationship hydration policy: the
// relationship stream and captured output materialization both read a committed
// row through it. An unreadable record fails either read; it must never become
// an absent row in an otherwise successful scan or retained search population.
func (b *BadgerEngine) readStreamEdgeItem(txn *badger.Txn, item *badger.Item) (*Edge, error) {
	key := item.Key()
	var edgeID EdgeID
	if len(key) > 1 {
		edgeID = EdgeID(key[1:])
	}
	var edge *Edge
	err := item.Value(func(value []byte) error {
		var decodeErr error
		edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), value, edgeID)
		return decodeErr
	})
	if err != nil {
		return nil, fmt.Errorf("reading relationship %q: %w", edgeID, err)
	}
	return edge, nil
}

// ApproximateSizeByFirstByte includes mixed SSTs and unflushed memtables in
// the per-family physical-byte estimate used by the metrics sweeper.
func (b *BadgerEngine) ApproximateSizeByFirstByte() ([256]uint64, error) {
	if !b.work.Enter() {
		return [256]uint64{}, ErrStorageClosed
	}
	defer b.work.Leave()
	return b.db.ApproximateSizeByFirstByte()
}
