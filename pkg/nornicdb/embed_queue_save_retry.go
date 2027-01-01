package nornicdb

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// nodeEmbeddingRetry is the DLQ entry. It retains no node body, properties,
// vectors, provider result or provider object.
// Like the existing MAIN index it has one small record per failed node.
// DLQ deadlines/order are process-local; terminal failure sidecars are durable.
type nodeEmbeddingRetry struct {
	revision storage.EmbeddingBodyRevision
	retryAt  time.Time
	order    uint64
	failures int

	since     time.Time // the first failure
	uncounted int       // of failures, those that don't count against the text
}

func (ew *EmbedWorker) dropNodeEmbeddingRetryLocked(id storage.NodeID) {
	delete(ew.nodeRetries, id)
	ew.retryCount.Store(int64(len(ew.nodeRetries)))
}

func (ew *EmbedWorker) dropNodeEmbeddingRetry(id storage.NodeID) {
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	ew.dropNodeEmbeddingRetryLocked(id)
}

func (ew *EmbedWorker) validNodeClaimLocked(id storage.NodeID) bool {
	ew.applyNodeUpdatesLocked()
	attempt, claimed := ew.claimedNodes[string(id)]
	return claimed && ew.currentAttemptLocked(attempt)
}

func (ew *EmbedWorker) currentAttemptLocked(attempt *nodeEmbeddingAttempt) bool {
	return attempt.token.ProviderGeneration == ew.embeddingEpoch.Load() && !attempt.invalidated
}

// Enqueue only journals IDs; it never waits for a storage claim to finish.
// The retry owner consumes notifications before selection and result validity.
func (ew *EmbedWorker) embeddingSnapshot(id storage.NodeID) (*storage.Node, error) {
	return ew.readEmbeddingNode(ew.ctx, id, false)
}

// observeNodeRevisionLocked is the sole update/reset decision. Notifications
// only prompt a read; MAIN discovery, fallback scans and claims use the same
// revision comparison. Every due retry requests a new provider result.
func (ew *EmbedWorker) observeNodeRevisionLocked(node *storage.Node) bool {
	changed := false
	if state := ew.nodeRetries[node.ID]; state != nil {
		same, err := state.revision.MatchesNode(ew.ctx, node)
		if err == nil && !same {
			ew.dropNodeEmbeddingRetryLocked(node.ID)
			changed = true
		}
	}
	if attempt := ew.claimedNodes[string(node.ID)]; attempt != nil {
		same, err := attempt.token.BodyRevision.MatchesNode(ew.ctx, node)
		if err == nil && !same {
			attempt.invalidated = true
			changed = true
		}
	}
	return changed
}

func (ew *EmbedWorker) applyNodeUpdatesLocked() {
	ew.applyNodeDeletionsLocked()
	if !ew.nodeUpdatesPending.Load() {
		return
	}
	ew.mu.Lock()
	updates := ew.nodeUpdates
	ew.nodeUpdates = nil
	ew.nodeUpdatesPending.Store(false)
	ew.mu.Unlock()
	matches := func(id string) bool {
		for {
			if _, ok := updates[id]; ok {
				return true
			}
			_, suffix, ok := strings.Cut(id, ":")
			if !ok {
				return false
			}
			id = suffix
		}
	}
	observed := make(map[storage.NodeID]bool)
	retryObservation := false
	observe := func(id storage.NodeID) {
		if observed[id] || !matches(string(id)) {
			return
		}
		observed[id] = true
		node, err := ew.embeddingSnapshot(id)
		if err != nil || node == nil {
			if nodeGone(node, err) {
				ew.dropNodeEmbeddingRetryLocked(id)
				ew.dropCallerAuthorityLocked(string(id))
				if attempt := ew.claimedNodes[string(id)]; attempt != nil {
					attempt.invalidated = true
				}
			} else {
				retryObservation = true
			}
			return
		}
		if ew.observeNodeRevisionLocked(node) {
			if _, claimed := ew.claimedNodes[string(id)]; claimed {
				return
			}
			// It waits in the index from now on, if it still is to be embedded.
			if ew.decide(id, node) == embeddingLeftOut {
				ew.dropCallerAuthorityLocked(string(id))
			} else {
				ew.addNodeToPendingEmbeddings(id)
			}
		}
	}
	for id := range ew.nodeRetries {
		observe(id)
	}
	for id := range ew.claimedNodes {
		observe(storage.NodeID(id))
	}
	if retryObservation {
		// A failed read is not an observed revision. Keep the original hints
		// in the existing journal for the next ordinary recovery pass.
		ew.mu.Lock()
		if ew.nodeUpdates == nil {
			ew.nodeUpdates = updates
		} else {
			for id := range updates {
				ew.nodeUpdates[id] = struct{}{}
			}
		}
		ew.nodeUpdatesPending.Store(true)
		ew.mu.Unlock()
	}
}

// nodesGone tells the queue that the storage has deleted a node or, with prefix, every
// node whose ID begins so. Unlike a write (Enqueue) that needs no read: the queue forgets
// them. It is called from a commit and never waits for a claim. If one is in progress, the
// deletion goes into the journal, which the next claim or count applies.
func (ew *EmbedWorker) nodesGone(id string, prefix bool) {
	if ew.claimMu.TryLock() {
		defer ew.claimMu.Unlock()
		ew.applyNodeDeletionsLocked()
		ew.forgetNodesLocked(goneNodes(id, prefix))
		return
	}
	ew.mu.Lock()
	defer ew.mu.Unlock()
	if ew.nodeDeletions == nil {
		ew.nodeDeletions = make(map[string]bool)
	}
	ew.nodeDeletions[id] = prefix
	ew.nodeDeletionsPending.Store(true)
}

// nodeWritten tells the queue that the storage has written a node, by whatever way. Only a
// failed node matters: it waits for its next attempt, and the write can have settled
// that. The next claim or count compares it with the stored one (applyNodeUpdatesLocked).
// While no node has failed, a write costs one atomic read.
func (ew *EmbedWorker) nodeWritten(id string) {
	if ew.retryCount.Load() == 0 {
		return
	}
	if ew.claimMu.TryLock() { // else a claim is in progress, and it is noted unseen
		failed := ew.nodeRetries[storage.NodeID(id)] != nil
		ew.claimMu.Unlock()
		if !failed {
			return
		}
	}
	ew.noteNodeUpdate(id)
}

func (ew *EmbedWorker) noteNodeUpdate(id string) {
	ew.mu.Lock()
	defer ew.mu.Unlock()
	if ew.nodeUpdates == nil {
		ew.nodeUpdates = make(map[string]struct{})
	}
	ew.nodeUpdates[id] = struct{}{}
	ew.nodeUpdatesPending.Store(true)
}

func (ew *EmbedWorker) applyNodeDeletionsLocked() {
	if !ew.nodeDeletionsPending.Load() {
		return
	}
	ew.mu.Lock()
	deletions := ew.nodeDeletions
	ew.nodeDeletions = nil
	ew.nodeDeletionsPending.Store(false)
	ew.mu.Unlock()
	for id, prefix := range deletions {
		ew.forgetNodesLocked(goneNodes(id, prefix))
	}
}

func goneNodes(id string, prefix bool) embeddingNodes {
	if prefix {
		return nodesUnder(id)
	}
	return embeddingNodes{id: id}
}

func (ew *EmbedWorker) forgetNodesLocked(gone embeddingNodes) {
	forEachOf(ew.nodeRetries, gone, ew.dropNodeEmbeddingRetryLocked)
	forEachOf(ew.callerJobs, gone, ew.dropCallerAuthorityLocked)
	forEachOf(ew.claimedNodes, gone, func(id string) { ew.claimedNodes[id].invalidated = true })
	forEachOf(ew.writtenMeanwhile, gone, func(id storage.NodeID) { delete(ew.writtenMeanwhile, id) })
}

// storeReplaced forgets the nodes of a store that a restore has replaced: a restored node
// can have the version of another body. The scan finds those of the restored one. Whoever
// has replaced the store says which nodes were in it (DB.nodesIn).
func (ew *EmbedWorker) storeReplaced(in func(id string) bool) {
	ew.claimMu.Lock()
	ew.applyNodeDeletionsLocked()
	ew.forgetNodesLocked(embeddingNodes{in: in})
	ew.claimMu.Unlock()
	ew.turns.ask()
}

// embeddingNodes are the nodes that something has happened to: one, or all that in names.
type embeddingNodes struct {
	id string
	in func(id string) bool
}

func nodesUnder(prefix string) embeddingNodes {
	return embeddingNodes{in: func(id string) bool { return strings.HasPrefix(id, prefix) }}
}

func forEachOf[K ~string, V any](entries map[K]V, nodes embeddingNodes, visit func(K)) {
	if nodes.in == nil {
		if _, ok := entries[K(nodes.id)]; ok {
			visit(K(nodes.id))
		}
		return
	}
	for id := range entries {
		if nodes.in(string(id)) {
			visit(id)
		}
	}
}

// All six provider dispatch routes and rejected saves converge on this owner.
// MaxRetries counts DLQ retries after the initial attempt, never inline calls.
func (ew *EmbedWorker) recordNodeFailureLocked(node *storage.Node, failure error) bool {
	ew.failed.Add(1)
	if ew.nodeRetries == nil {
		ew.nodeRetries = make(map[storage.NodeID]*nodeEmbeddingRetry)
	}
	state := ew.nodeRetries[node.ID]
	if state == nil {
		state = &nodeEmbeddingRetry{revision: node.EmbeddingRevision(), since: time.Now()}
		ew.nodeRetries[node.ID] = state
		ew.retryCount.Store(int64(len(ew.nodeRetries)))
	}
	state.failures++
	limit := ew.config.MaxRetries
	if limit < 0 {
		limit = 0
	}
	ew.retrySequence++
	state.order = ew.retrySequence // Every failure rejoins the DLQ tail.
	delay := ew.retryBackoff(state.failures)
	if requested, ok := retryDelay(failure); ok && requested > delay {
		delay = requested
	}
	state.retryAt = time.Now().Add(delay)
	// Crossing the allowance requests a durable failure marker; it does not
	// retire this retry. Only accepted outcome delivery transfers ownership.
	return state.failures-state.uncounted > limit
}

// retryBackoff is the wait after so many failures in a row.
func (ew *EmbedWorker) retryBackoff(failures int) time.Duration {
	base, cap := ew.config.ProviderRetryBackoff, ew.config.ProviderRetryBackoffMax
	if base <= 0 {
		base = time.Second
	}
	if cap < base {
		cap = 30 * time.Second
		if cap < base {
			cap = base
		}
	}
	delay := base
	for i := 1; i < failures && delay < cap; i++ {
		if delay > cap/2 {
			delay = cap
		} else {
			delay *= 2
		}
	}
	return delay
}

func (ew *EmbedWorker) failNodeEmbedding(node *storage.Node, failure error) bool {
	ew.claimMu.Lock()
	valid := ew.validNodeClaimLocked(node.ID) && ew.ctx.Err() == nil
	park, firstFailure := false, false
	if valid {
		firstFailure = ew.nodeRetries[node.ID] == nil
		park = ew.recordNodeFailureLocked(node, failure)
	}
	ew.claimMu.Unlock()
	if park {
		ew.markNodeEmbeddingFailed(ew.ctx, node.ID, failure, node)
	}
	return firstFailure // A repeatedly rejected retry is not progress.
}

// failNodeReadLocked has a node that can't be read now wait for its next attempt, as one
// that the provider has failed does, so that it holds up no other. It has no version until
// it is read, and then it starts anew: it is never listed as failed for good.
func (ew *EmbedWorker) failNodeReadLocked(id storage.NodeID, mark storage.EmbeddingMark, failure error) {
	if ew.nodeRetries[id] == nil {
		fmt.Printf("⚠️ Failed to read node %s for embedding, it will be tried again: %s\n", id, compactWorkerError(failure, 300))
	}
	ew.recordNodeFailureLocked(&storage.Node{ID: id}, failure)
	ew.nodeRetries[id].revision = storage.EmbeddingBodyRevision{}
	ew.markNodeEmbedded(mark)
}

// storeUnusable tells an error that concerns every node from one of a single node.
func (ew *EmbedWorker) storeUnusable(err error) bool {
	return err != nil && (ew.ctx.Err() != nil || errors.Is(err, storage.ErrStorageClosed) || errors.Is(err, storage.ErrStorageRestoring))
}

func (ew *EmbedWorker) invalidateNodeEmbeddingRetries() {
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	ew.clearNodeEmbeddingRetriesLocked()
}

func (ew *EmbedWorker) clearNodeEmbeddingRetriesLocked() {
	for id := range ew.nodeRetries {
		if _, claimed := ew.claimedNodes[string(id)]; claimed {
			continue
		} // release owns its requeue
		ew.addNodeToPendingEmbeddings(id)
	}
	ew.nodeRetries, ew.providerTurns = nil, nil
	ew.retryCount.Store(0)
	// Resets retire active caller bindings. Durable markers keep those
	// attempts parked until a caller authorizes another retry.
	ew.clearCallerAuthoritiesLocked()
}

// nextEmbeddingNodeID runs under claimMu. Storage markers for DLQ IDs are
// consumed while seeking fresh work; the retry owner keeps those IDs and its
// deadline wakes the worker independently of the storage index.
//
// The order is: a node that waits for its first attempt; a failed one that is due; one that
// was written meanwhile (noteWrittenLocked). After one turn of another node the last counts
// as the first again, so that new nodes don't hold it up in their turn.
//
// mark is the one by which the search has found the node, if it is still there.
func (ew *EmbedWorker) nextEmbeddingNodeID(now time.Time, mainOnly bool) (next storage.NodeID, mark storage.EmbeddingMark, _ error) {
	// MAIN is the storage pending index. A body update restores a DLQ ID to
	// that index; detect it even when the update did not call Enqueue.
	ew.endProviderWaitsLocked(now, nil)
	blockedMain, searchedAll := false, false
	ew.searchEndedEarly = false
	var unreadable error
	var skipped storage.NodeID
	var written []storage.NodeID // passed over
	defer func() {
		delete(ew.writtenMeanwhile, next)
		for _, id := range written {
			if id != next {
				ew.addNodeToPendingEmbeddings(id)
			}
		}
	}()
	due := sync.OnceValue(func() storage.NodeID { return ew.dueRetryLocked(now) })
	for attempts, bound := 0, len(ew.nodeRetries)+len(ew.claimedNodes)+len(ew.writtenMeanwhile)+1; attempts < bound; attempts++ {
		pending, err := ew.findNodeWithoutEmbedding(ew.ctx)
		if errors.Is(err, storage.ErrPendingNodeUnreadable) {
			unreadable = err // reported if there is nothing else to do
		} else if err != nil {
			return "", mark, err
		}
		if pending == nil {
			maps.DeleteFunc(ew.writtenMeanwhile, func(id storage.NodeID, _ bool) bool { return !slices.Contains(written, id) }) // they wait no more
			searchedAll = true
			break
		}
		if pending.ID == skipped {
			blockedMain = true
			break
		} // Index deletion did not advance.
		if attempt := ew.claimedNodes[string(pending.ID)]; attempt != nil {
			attempt.markTaken = true
		}
		if waited, again := ew.writtenMeanwhile[pending.ID]; again && (!waited || !mainOnly && due() != "") {
			ew.writtenMeanwhile[pending.ID] = true
			written = append(written, pending.ID)
			skipped = pending.ID
			ew.markNodeEmbedded(pending.EmbeddingMark())
			continue
		}
		if state := ew.nodeRetries[pending.ID]; state != nil {
			// Finder projections need only identify the node. Retry metadata
			// compares the authoritative body, never a partial index projection.
			body, err := ew.embeddingSnapshot(pending.ID)
			if ew.storeUnusable(err) {
				return "", mark, err
			}
			if err == nil && body != nil && ew.observeNodeRevisionLocked(body) {
				// New body attempt; the next attempt requests a new provider result.
			} else {
				blockedMain = true
				skipped = pending.ID
				ew.markNodeEmbedded(pending.EmbeddingMark())
				continue
			}
		}
		if _, claimed := ew.claimedNodes[string(pending.ID)]; !claimed {
			return pending.ID, pending.EmbeddingMark(), nil
		}
		blockedMain = true
		skipped = pending.ID
		ew.markNodeEmbedded(pending.EmbeddingMark())
	}
	// A mark that could not be removed, or that others put back meanwhile, can hide a node behind it.
	searches := storage.SearchesPendingEmbeddings(ew.storage)
	ew.searchEndedEarly = searches && !searchedAll
	// Engines without a mutable pending index cannot advance past a DLQ
	// candidate by removing its marker. Use their generic node stream and the
	// same storage eligibility predicate, excluding the retry owner's IDs.
	// A store whose pending index was searched above has nothing more to offer: the
	// walk would read every node with its vectors while claimMu is held (N152-1402).
	if _, indexed := ew.storage.(EmbeddingIndexManager); (blockedMain || !indexed) && !searches && len(ew.nodeRetries)+len(ew.claimedNodes) > 0 {
		var fresh storage.NodeID
		scanErr := ew.storage.StreamNodesWithOptions(ew.ctx, storage.StreamNodesOptions{WithEmbeddings: true}, func(node *storage.Node) error {
			if _, claimed := ew.claimedNodes[string(node.ID)]; claimed || slices.Contains(written, node.ID) || ew.decide(node.ID, node) != embeddingSend || !ew.providerWaitLocked(node.ID).IsZero() {
				return nil
			}
			if ew.nodeRetries[node.ID] != nil {
				snapshot, err := ew.embeddingSnapshot(node.ID)
				if ew.storeUnusable(err) {
					return err
				}
				if err != nil || snapshot == nil || !ew.observeNodeRevisionLocked(snapshot) {
					return nil
				}
			}
			fresh = node.ID
			return storage.ErrIterationStopped
		})
		if scanErr != nil && !errors.Is(scanErr, storage.ErrIterationStopped) {
			return "", mark, scanErr
		}
		if fresh != "" {
			return fresh, mark, nil
		}
	}
	switch {
	case !mainOnly && due() != "":
		return due(), mark, nil
	case len(written) > 0:
		return written[0], mark, nil
	case mainOnly:
		return "", mark, nil
	}
	return "", mark, unreadable
}

// dueRetryLocked is the failed node that has waited longest for its next attempt, if one may
// be tried now.
func (ew *EmbedWorker) dueRetryLocked(now time.Time) (due storage.NodeID) {
	var order uint64
	for id, state := range ew.nodeRetries {
		_, claimed := ew.claimedNodes[string(id)]
		if !claimed && ew.decide(id, nil) == embeddingSend && ew.providerWaitLocked(id).IsZero() && !now.Before(state.retryAt) && (due == "" || state.order < order) {
			due, order = id, state.order
		}
	}
	return due
}

// Reuse the worker's existing idle wait rather than spawning retry goroutines.
func (ew *EmbedWorker) nodeEmbeddingRetryDelay(delay time.Duration) time.Duration {
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	ew.applyNodeUpdatesLocked()
	if ew.searchEndedEarly {
		delay = min(delay, time.Second)
	}
	until := func(next time.Time) { delay = min(delay, max(time.Until(next), 100*time.Millisecond)) }
	for id, state := range ew.nodeRetries {
		if _, claimed := ew.claimedNodes[string(id)]; claimed || ew.decide(id, nil) != embeddingSend || !ew.providerWaitLocked(id).IsZero() {
			continue
		}
		until(state.retryAt)
	}
	for _, turn := range ew.providerTurns {
		if !turn.until.IsZero() {
			until(turn.until)
		}
	}
	return delay
}

// Every claim goes through the ordinary provider dispatch. No rejected-save
// payload survives into a retry; the DLQ owns only revision and scheduling.
func (ew *EmbedWorker) claimNextNodeResult(selections ...embeddingSelection) (*storage.Node, bool, error) {
	return ew.claimNextNodeResultFrom(false, ew.embeddingSelection(selections))
}

// claimNodeBatch finishes a MAIN batch before requesting any DLQ result.
// Every returned node has a fresh claim and needs a provider request.
func (ew *EmbedWorker) claimNodeBatch(limit int, selections ...embeddingSelection) ([]*storage.Node, bool, error) {
	nodes := make([]*storage.Node, 0, limit)
	progressed := false
	for attempts := 0; attempts < limit; attempts++ {
		// Finish the MAIN batch before selecting or saving any DLQ entry.
		node, advanced, err := ew.claimNextNodeResultFrom(len(nodes) > 0, ew.embeddingSelection(selections))
		if err != nil {
			for _, claimed := range nodes {
				ew.handBack(claimed.ID, false) // no provider owns this claim yet
			}
			return nil, progressed, err
		}
		progressed = progressed || advanced
		if node == nil {
			if advanced {
				continue
			}
			break
		}
		nodes = append(nodes, node)
		if len(nodes) == 1 {
			limit = ew.textsForCall(node.ID, limit)
		}
	}
	return nodes, progressed, nil
}
