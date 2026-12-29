package search

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A live write never waits for an index build. BuildIndexes owns buildMu for
// the whole build, and its population and checkpoint restoration must not be
// overtaken by a live write (buildMu's contract). While a build owns buildMu,
// or waits to own it, every operation that changes what the search indexes
// hold is therefore prepared at the call and handed to the build, which
// installs it later in arrival order (the build sequence). The contract: the
// indexes after the build, and every outcome reported to a caller, equal those
// of the same calls made one after another once the build has finished. A
// write becomes visible when the build installs it. Full search and optioned
// vector reads (Qdrant) require a complete build. Cypher's scalar vector
// query can use vectors already indexed during warmup. It cannot see a
// queued write until installation.
//
// The baseline has one owner: the build reads it through one storage read
// snapshot (storage.ReadSnapshot), opened after the queue, so every write the
// queue holds comes after it. Nodes are installed from the snapshot (or from
// the restored files), then the saved graph, then the relationships streamed
// from the snapshot; only then are the queued operations installed, once, in
// order (completeBuildPopulation). Nothing from the baseline is installed
// after a queued write, so no write can be overtaken by an older copy. An
// engine without read snapshots gives the build no baseline to order writes
// against: there, writes wait for the build.
//
// Preparing at the call (queueBuildWrite) captures the temporal decision and
// checks the live path reports as errors. A payload call owns an independent
// copy. A committed refresh instead transfers its typed identity reservation;
// storage owns its data and the build reads it under that identity's lane. The dimension decision has one owner
// (vectorNeedsOrderedDecision): unless the dimensions are fixed, it depends on
// the index state everything ahead in the sequence leaves (the build's own
// stored vectors, a removal of the last vector), so an operation carrying a
// vector waits for the build and is decided in order by the live path. A
// synchronous payload caller therefore always gets the dimension error the
// serial order would give. A stored-state refresh is instead queued and its
// entry decision made at install in order, so a committed write never waits
// for the build.
//
// Caller-owned payload copies share a memory reservation (fitsLocked): at
// most 64 MiB and no more than the runtime's soft-limit headroom when the queue
// opens. A payload copy past it waits for the build. Committed refreshes never
// wait for that reservation: their metadata grows with distinct changed
// identities, and repeated accepted updates coalesce at their newest position. A build that
// finishes while another waits for buildMu leaves the rest of the sequence to
// that build, so nothing is installed between its final save and the next
// build's restore.
//
// A build ends although writes never stop (endBuildWrites). It does not wait
// for an empty queue: it takes what is queued a fixed number of times, and each
// time it takes a set that no longer grows. The last set is handed over: the
// queue closes, buildMu is released, and the build installs that set beside
// live writes, which from then on install themselves. Readiness follows when
// the set is installed. So the work left before readiness is what was written
// until the queue closed, and nothing a client does later adds to it.
//
// In the hand-over two refreshes of one identity keep their order through its
// lane and reservation. Refreshes of different identities do not depend on each
// other, with two exceptions they share with any two concurrent live writes:
// which entry an index memory budget still has room for, and which vector
// gives an index without vectors its dimension when none is fixed. An operation
// that does depend on what is ahead of it (a payload call, an administrative
// operation) waits until the hand-over is done.
//
// Index memory budgets are enforced at install for stored-state refreshes,
// which are queued like any other build write. A payload call under a budget
// keeps waiting for buildMu, so it still returns the budget's real answer.
//
// An operational failure while installing an acknowledged write is returned
// by BuildIndexes, including its final drain. Other accepted writes are still
// installed in order, and the failed build does not publish readiness.

// deferredIndexWrite is one operation prepared for the build sequence.
type deferredIndexWrite struct {
	// order merges stored identity refreshes with payload and administrative calls.
	order  uint64
	stored RefreshRetry

	node   *storage.Node // IndexNode
	nodeID string        // RemoveNode
	edge   *storage.Edge // IndexEdge
	edgeID string        // RemoveEdge
	apply  func()        // an administrative operation (orderWithBuild)
	// afterBuild delivers error-path ownership only after buildMu is released.
	afterBuild func()
	// dims marks an administrative operation that can change the dimension
	// decision (orderDimensionChange).
	dims bool
	// current is the node's temporal currency, decided at the call.
	current bool
	// atEnd marks an administrative operation that changes the build's own
	// saves (the persistence toggle): it, and everything after it, is installed
	// only once the build has made them (endBuildWrites).
	atEnd bool
	// relationship marks edge or edgeID as a relationship-search update
	// (IndexRelationship, RemoveRelationship). Its text and source depend on
	// settings ordered in this sequence, so it is ordered here too.
	relationship bool
	// refresh marks node or edge as the stored state a storage-following
	// refresh installs: entry by entry (installStored), so an entry a budget
	// or a dimension refuses is decided on its own and is not a build failure.
	refresh bool
	// incomplete is a refresh image without hydrated chunk coordinates. A
	// queued settings change can require vectors before the build drains it.
	incomplete bool
	// valid, when set, is checked when the write is installed, before it is
	// applied: false means a later write superseded it (a refresh whose
	// reservation is no longer current), so it is skipped. It is called with
	// buildMu owned and takes its own lock.
	valid func() bool
	// size is the payload the queue retains for the operation.
	size int
}

// buildNodeAdmissionError identifies the snapshot generation whose replacement
// could not be admitted. A later build owns a newer stored baseline.
type buildNodeAdmissionError struct {
	cause      error
	generation uint64
}

func (e *buildNodeAdmissionError) Error() string { return e.cause.Error() }
func (e *buildNodeAdmissionError) Unwrap() error { return e.cause }

type buildWriteQueue struct {
	generation atomic.Uint64
	open       atomic.Bool // fast path: a build owns or awaits buildMu
	// deferring is set while the queue's builds read through a storage
	// snapshot; without one writes wait for the build.
	deferring atomic.Bool
	mu        sync.Mutex
	// owners counts builds that own or await buildMu. The queue stays open
	// until the last of them has installed it.
	owners    int
	writes    []deferredIndexWrite
	stored    map[string]deferredIndexWrite
	nextOrder uint64
	// populated is set once the build's baseline is installed; from then on
	// every queued operation may be installed.
	populated bool
	// pendingOps counts queued operations that change a setting an entry
	// decision reads (the dimension mode, the embedding space, the index
	// flags) and are not installed yet.
	pendingOps int
	// bytes is the payload retained by the queued operations; headroom is
	// the smaller of the runtime's soft-limit allowance and the queue cap.
	bytes, headroom int
	// flags, when flagsQueued, are the index flags the queued SetIndexFlags
	// calls leave (bm25, vector).
	flags       [2]bool
	flagsQueued bool
	afterBuild  []func()
	// ending is set, under mu, while a build installs the last of the sequence
	// (endBuildWrites). An ordered operation, which must come after all of it,
	// waits until the channel is closed.
	ending atomic.Pointer[chan struct{}]
}

// A build must not retain unbounded caller-owned payload copies. Payload
// callers past this reservation wait and install; already-committed refreshes
// retain identities only and never wait for copied-payload capacity.
const buildWriteQueueMaxBytes = 64 << 20

// beginBuildWrites opens the queue for a build about to take buildMu.
// deferring reports that the build reads its baseline through a storage
// snapshot; otherwise writes wait for it.
func (s *Service) beginBuildWrites(deferring bool) {
	q := &s.buildWrites
	q.mu.Lock()
	if q.owners == 0 {
		q.headroom = int(memory.RuntimeLiveHeapHeadroom())
		if q.headroom < 0 || q.headroom > buildWriteQueueMaxBytes {
			q.headroom = buildWriteQueueMaxBytes
		}
		q.deferring.Store(deferring)
	}
	q.owners++
	q.open.Store(true)
	q.mu.Unlock()
}

// startBuildWrites starts this build's part of the sequence once it owns
// buildMu.
func (s *Service) startBuildWrites() {
	q := &s.buildWrites
	q.mu.Lock()
	q.generation.Add(1)
	q.populated = false
	q.mu.Unlock()
}

// endBuildWrites ends this build's part of the sequence and, for the last
// build, publishes its outcome. Caller owns buildMu; endBuildWrites releases it
// through unlock before the hand-over. A build that another one waits for leaves
// the rest of the sequence, and publication, to it.
//
// Ordered operations, with the refreshes queued before the last of them, are
// installed under buildMu; further refreshes are still only queued. Then the
// files the build saved are published, once, unless something failed until here.
// What is installed after the build saved them is saved like any later write
// (schedulePersist).
func (s *Service) endBuildWrites(ctx context.Context, buildErr error, unlock func()) (error, []func()) {
	s.ready.Store(false)
	if buildErr != nil {
		s.population.state.Store(populationFailed)
	}
	q := &s.buildWrites
	generation := q.generation.Load()
	ordered, ending, last := q.takeOrdered()
	if !last {
		err := s.finishPopulationPersistence(ctx, buildErr, true, false)
		s.yieldBuildOutcome(err)
		return err, nil
	}
	defer q.end(ending)
	savesAfterwards := s.population.savesAfterwards
	s.population.savesAfterwards = false
	resultErr := errors.Join(buildErr, s.applyBuildWrites(ordered))
	resultErr = s.finishPopulationPersistence(ctx, resultErr, false, savesAfterwards)

	s.setBuildPhase("installing_queued_writes")
	rest, last := q.close()
	if !last {
		s.yieldBuildOutcome(resultErr)
		return resultErr, nil
	}
	unlock()
	for _, write := range rest {
		resultErr = errors.Join(resultErr, s.installHandedOver(write))
	}
	if resultErr == nil {
		resultErr = s.populationContextError(ctx)
	}
	notifications := s.publishBuildOutcome(generation, resultErr)
	if resultErr == nil && savesAfterwards {
		notifications = append(notifications, func() {
			s.RunBackgroundTask(func() { s.runPersistWithContext(s.lifecycleCtx) })
		})
	}
	return resultErr, notifications
}

// yieldBuildOutcome records the outcome of a build that leaves readiness to the
// build waiting for buildMu. The service stays building for it.
func (s *Service) yieldBuildOutcome(err error) {
	s.setBuildPhase("idle")
	s.recordBuildOutcome(err)
}

// publishBuildOutcome publishes the outcome of the build that started
// generation, unless a later one has begun since: that one owns readiness, and
// may even have published it. It returns the notifications the build owes.
func (s *Service) publishBuildOutcome(generation uint64, err error) []func() {
	q := &s.buildWrites
	q.mu.Lock()
	defer q.mu.Unlock()
	notifications := q.afterBuild
	q.afterBuild = nil
	if q.owners > 0 || q.generation.Load() != generation {
		return notifications
	}
	s.recordBuildOutcome(err)
	if err == nil {
		s.publishReady()
	} else {
		s.setBuildPhase("idle")
	}
	s.building.Store(false)
	s.indexChanged()
	return notifications
}

// publishReady is the one way a service becomes ready, by a build or without one
// (MarkReadyDisabled).
func (s *Service) publishReady() {
	s.setBuildPhase("ready")
	s.ready.Store(true)
	s.indexChanged()
}

// installHandedOver installs one queued refresh as a live write does: buildMu
// is only shared, and the graph work comes after every lock another writer may
// wait for. A build that has begun meanwhile queues the refresh again.
func (s *Service) installHandedOver(write deferredIndexWrite) error {
	queued, err := s.readLockOrQueue(s.LifetimeContext(), write)
	if queued || err != nil {
		return err
	}
	owed, err := func() (graphWork, error) {
		defer s.buildMu.RUnlock()
		return s.applyBuildWrite(write)
	}()
	s.doGraphWork(owed)
	return err
}

// leaveToNextLocked gives up this build's ownership when another build waits.
func (q *buildWriteQueue) leaveToNextLocked() bool {
	if q.owners <= 1 {
		return false
	}
	q.owners--
	return true
}

// takeOrdered begins the end of the sequence. It takes every ordered operation
// with the refreshes queued before the last of them; from here on an ordered
// operation waits for ending, so none is left behind. last is false when another
// build waits: then nothing is taken.
func (q *buildWriteQueue) takeOrdered() (writes []deferredIndexWrite, ending *chan struct{}, last bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.leaveToNextLocked() {
		return nil, nil, false
	}
	done := make(chan struct{})
	q.ending.Store(&done)
	if n := len(q.writes); n > 0 {
		writes = q.takeBeforeLocked(n, q.writes[n-1].order)
	}
	return writes, &done, true
}

// close closes the queue and takes what is left: refreshes only, since ordered
// operations wait since takeOrdered. last is as for takeOrdered.
func (q *buildWriteQueue) close() (rest []deferredIndexWrite, last bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.leaveToNextLocked() {
		return nil, false
	}
	rest = q.takeLocked(len(q.writes))
	q.owners--
	q.open.Store(false)
	q.deferring.Store(false)
	q.flagsQueued = false
	return rest, true
}

// end lets the ordered operations waiting for this build's end go on.
func (q *buildWriteQueue) end(ending *chan struct{}) {
	q.ending.CompareAndSwap(ending, nil)
	close(*ending)
}

// awaitEnd waits while a build installs the last of the sequence.
func (q *buildWriteQueue) awaitEnd() {
	for ending := q.ending.Load(); ending != nil; ending = q.ending.Load() {
		<-*ending
	}
}

// defers is the one decision, for an operation that depends on what is ahead of
// it, whether it goes into the queue or runs live. It waits while a build installs
// the last of the sequence. The queue closes meanwhile, so whether that goes on is
// looked at after whether the queue is open.
func (s *Service) defers() bool {
	q := &s.buildWrites
	for {
		open := q.open.Load() && s.buildDefersWrites()
		if q.ending.Load() == nil {
			return open
		}
		q.awaitEnd()
	}
}

// lockBuildInOrder and rLockBuildInOrder take buildMu for an operation that
// depends on what is ahead of it. A build releases buildMu before it installs the
// last of the sequence, so whoever waited for the lock may get it in between:
// whether it is the operation's turn is decided once the lock is held.
func (s *Service) lockBuildInOrder() {
	for s.buildMu.Lock(); !s.hasTurn(); s.buildMu.Lock() {
		s.buildMu.Unlock()
		s.buildWrites.awaitEnd()
	}
}

// unlockBuild ends a build or a clear. A refresh that has read before that reads again
// (applyReservedIndexMutation).
func (s *Service) unlockBuild() {
	s.populations.Add(1)
	s.buildMu.Unlock()
}

func (s *Service) rLockBuildInOrder() {
	for s.buildMu.RLock(); !s.hasTurn(); s.buildMu.RLock() {
		s.buildMu.RUnlock()
		s.buildWrites.awaitEnd()
	}
}

// hasTurn reports, to an operation holding buildMu, that no build installs what is
// ahead of it. None can begin to while buildMu is held.
func (s *Service) hasTurn() bool { return s.buildWrites.ending.Load() == nil }

// completeBuildPopulation records that the build's baseline is installed and
// installs every queued operation, administrative ones included, in order.
// Caller is the build, before it saves the base indexes.
func (s *Service) completeBuildPopulation() error {
	q := &s.buildWrites
	q.mu.Lock()
	q.populated = true
	q.mu.Unlock()
	if err := s.drainBuildWrites(); err != nil {
		return err
	}
	s.population.state.Store(populationComplete)
	return nil
}

// queueBuildWrite prepares write for the build that owns or awaits buildMu
// and reports whether it queued it. Outside a build it costs one atomic load.
// An entry decision reads only inputs no queued operation ahead can change:
// the caller's data (copied), the temporal decision, and the settings while
// no setting change is queued. An error from the checks the live path
// reports is returned and nothing is queued, as a write that waited would
// have failed; a storage-following refresh is the exception: an embedding of
// other dimensions refuses that entry only, so the write is queued and the
// refusal returned with it, as the live install reports it. wait reports that the outcome depends on the operations ahead
// (vectorNeedsOrderedDecision, a queued setting change) or that the copy does
// not fit the queue's memory reservation (queueFitsLocked): the write waits
// for the build and the live path decides it in order. Administrative
// operations carry no payload and are always queued. Any operation but a
// stored refresh waits here while a build installs the last of the sequence,
// and then runs live.
func (s *Service) queueBuildWrite(ctx context.Context, write deferredIndexWrite) (queued, wait bool, err error) {
	q := &s.buildWrites
	call := write
	if write.hasStoredRefresh() {
		if !q.open.Load() || !s.buildDefersWrites() {
			return false, false, nil
		}
	} else if !s.defers() {
		return false, false, nil
	}
	if write.incomplete {
		return false, false, errRefreshNeedsVectors
	}
	// A payload call under an index memory budget waits for the build, so it
	// still returns the budget's answer synchronously. Stored-state refreshes
	// are queued and decide an entry refusal in order at install.
	if !write.refresh && !write.relationship && (write.node != nil || write.edge != nil) && s.indexMemoryBudgetConfigured() {
		return false, true, nil
	}
	var refused error
	switch {
	case write.node != nil:
		generation := q.generation.Load()
		current, wait, admission := s.admitQueuedNode(ctx, write.node, write.refresh)
		if admission != nil && !(write.refresh && errors.Is(admission, ErrDimensionMismatch)) {
			if write.refresh {
				return false, false, &buildNodeAdmissionError{cause: admission, generation: generation}
			}
			return false, false, admission
		}
		if wait {
			return false, true, nil
		}
		write.current = current
		refused = admission
	case write.edge != nil && !write.relationship:
		// An edge's vectors are judged at install, by the dimensions and
		// flags of its turn; only automatic dimensions make that turn's
		// dimensions unknown at the call. A stored-state refresh is decided
		// there in order instead of waiting.
		if !write.refresh && s.firstEdgeVectorDimensions(write.edge) > 0 && !s.vectorDimensionsFixed.Load() {
			return false, true, nil
		}
	}
	if write.hasStoredRefresh() {
		// Admission has succeeded. Storage owns this payload; retain only the
		// identity and reservation, not another copy of its vectors. Unlike a
		// synchronous payload call this accepted commit must not wait for buildMu.
		return s.queueStoredBuildWrite(write, refused)
	}
	var nodeSize, edgeSize int
	write.node, nodeSize = copyQueuedNode(write.node)
	write.edge, edgeSize = copyQueuedEdge(write.edge)
	write.size = max(nodeSize+edgeSize, queuedEntryBytes)
	q.mu.Lock()
	if q.ending.Load() != nil {
		q.mu.Unlock()
		return s.queueBuildWrite(ctx, call)
	}
	defer q.mu.Unlock()
	if q.owners == 0 {
		return false, false, nil
	}
	if write.apply == nil && !q.fitsLocked(write.size) {
		return false, true, nil
	}
	q.appendLocked(write)
	q.bytes += write.size
	if write.dims {
		q.pendingOps++
	}
	return true, false, refused
}

// fitsLocked reports whether size more retained bytes fit the queue's
// reservation. Caller holds q.mu.
func (q *buildWriteQueue) fitsLocked(size int) bool {
	return q.headroom < 0 || q.bytes+size <= q.headroom
}

// orderIndexFlags is SetIndexFlags in the build sequence. changed is decided
// against the flags the operations ahead leave, as in the serial order, in
// the same section that publishes this call's flags.
func (s *Service) orderIndexFlags(bm25Enabled, vectorEnabled bool) (changed bool) {
	set := func() {
		prevBM25 := s.bm25Enabled.Swap(bm25Enabled)
		prevVec := s.vectorEnabled.Swap(vectorEnabled)
		if prevBM25 != bm25Enabled || prevVec != vectorEnabled {
			s.indexChanged()
		}
	}
	next := [2]bool{bm25Enabled, vectorEnabled}
	q := &s.buildWrites
	for s.defers() {
		q.mu.Lock()
		if q.ending.Load() != nil {
			q.mu.Unlock()
			continue
		}
		if q.owners > 0 {
			previous := [2]bool{s.bm25Enabled.Load(), s.vectorEnabled.Load()}
			if q.flagsQueued {
				previous = q.flags
			}
			changed = previous != next
			q.flags, q.flagsQueued = next, true
			q.appendLocked(deferredIndexWrite{apply: set, dims: true, size: queuedEntryBytes})
			q.bytes += queuedEntryBytes
			q.pendingOps++
			q.mu.Unlock()
			return changed
		}
		q.mu.Unlock()
		break
	}
	s.rLockBuildInOrder()
	defer s.buildMu.RUnlock()
	changed = s.bm25Enabled.Load() != bm25Enabled || s.vectorEnabled.Load() != vectorEnabled
	set()
	return changed
}

// orderWithBuild runs an administrative operation that changes what a write
// applies to (a property-vector index removal, an indexing setting, the
// dimension mode) in the build sequence: while a build owns or awaits buildMu
// it is installed behind the writes already acknowledged and after the
// build's baseline, so the final state equals that of the same calls made one
// after another; otherwise it runs now, and no build begins meanwhile.
func (s *Service) orderWithBuild(op func()) {
	s.orderOperation(deferredIndexWrite{apply: op})
}

// orderOperation queues an administrative operation or runs it under buildMu.
func (s *Service) orderOperation(write deferredIndexWrite) {
	if queued, _ := s.readLockOrQueue(s.LifetimeContext(), write); queued {
		return
	}
	defer s.buildMu.RUnlock()
	write.apply()
}

// orderDimensionChange is orderWithBuild for an operation that can change the
// dimension decision (the dimension mode, the embedding space, the index
// flags): until it is installed, a write carrying a vector waits for the
// build (vectorNeedsOrderedDecision).
func (s *Service) orderDimensionChange(op func()) {
	s.orderOperation(deferredIndexWrite{apply: op, dims: true})
}

// orderWithBuildEnd is orderWithBuild for an operation that changes the
// build's own saves (the persistence toggle): in the serial order it comes
// after them, so it is installed once the build has made them
// (endBuildWrites).
func (s *Service) orderWithBuildEnd(op func()) {
	s.orderOperation(deferredIndexWrite{apply: op, atEnd: true})
}

// orderRelationshipUpdate runs update, a relationship-search update, in the
// build sequence: queued with write, or, when its copy does not fit the
// queue's reservation, after the build; otherwise now.
func (s *Service) orderRelationshipUpdate(write deferredIndexWrite, update func()) {
	queued, wait, _ := s.queueBuildWrite(s.LifetimeContext(), write)
	if queued {
		return
	}
	if wait {
		s.rLockBuildInOrder()
		defer s.buildMu.RUnlock()
	}
	update()
}

func (q *buildWriteQueue) opApplied() {
	q.mu.Lock()
	q.pendingOps--
	q.mu.Unlock()
}

// admitQueuedNode decides at the call what the live path would decide, from
// inputs no queued operation ahead can change: the node's temporal currency
// (returned, and installed as decided) and the dimension rule for its
// explicit embeddings. The index flags are read at install, by the node's
// turn; at the call only while no setting change is queued. A node carrying
// a vector waits while its dimension decision depends on the operations
// ahead (vectorNeedsOrderedDecision); a stored-state refresh is instead
// queued and decided at install in order.
func (s *Service) admitQueuedNode(ctx context.Context, node *storage.Node, refresh bool) (current, wait bool, err error) {
	pending := s.settingChangeQueued()
	if !pending && !s.bm25Enabled.Load() && !s.vectorEnabled.Load() {
		return false, false, nil
	}
	current, err = s.shouldIndexNode(ctx, node)
	if err != nil || !current {
		return current, false, err
	}
	if s.firstVectorDimensions(node) == 0 || (!pending && !s.vectorEnabled.Load()) {
		return true, false, nil
	}
	if s.vectorNeedsOrderedDecision() {
		if refresh {
			return true, false, nil
		}
		return true, true, nil
	}
	return true, false, s.checkEmbeddingDimensions(node)
}

// vectorNeedsOrderedDecision is the one owner of the dimension decision for an
// operation carrying a vector. Unless the dimensions are fixed, whether the
// vector is accepted, and which dimensions it gives an empty index, depends on
// the index state left by everything ahead of it in the sequence: the build's
// own stored vectors (a forced rebuild clears the index first), a removal of
// the last vector, a setting change. That state exists only once those are
// installed, so the operation waits for the build and the live path decides
// it in order. With fixed dimensions the decision depends only on the vector
// and is made at the call, unless a setting change is queued.
func (s *Service) vectorNeedsOrderedDecision() bool {
	return !s.vectorDimensionsFixed.Load() || s.settingChangeQueued()
}

// settingChangeQueued reports a queued, not yet installed, change of a
// setting an entry decision reads (the dimension mode, the embedding space,
// the index flags).
func (s *Service) settingChangeQueued() bool {
	q := &s.buildWrites
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pendingOps > 0
}

// adoptBuildVectorDimensions is the build's choice of the index dimensions
// from a stored vector, for node batches and streamed edges alike. Caller is
// the build.
func (s *Service) adoptBuildVectorDimensions(dims int) {
	if dims <= 0 {
		return
	}
	s.maybeAutoSetVectorDimensions(dims)
}

// adoptBuildBatchDimensions applies IndexNode's rule to a batch of a rebuild
// from storage: the first vector of an empty index whose dimension isn't fixed
// sets the dimension, whichever stored node carries it. A node without a
// vector (a document, a Qdrant collection's metadata node) never decides it.
func (s *Service) adoptBuildBatchDimensions(batch []*storage.Node) {
	s.adoptBuildVectorDimensions(s.firstBatchDimensions(batch))
}

// firstBatchDimensions is the dimension of the first vector in batch, or 0.
func (s *Service) firstBatchDimensions(batch []*storage.Node) int {
	for _, node := range batch {
		if dims := s.firstVectorDimensions(node); dims > 0 {
			return dims
		}
	}
	return 0
}

// readLockOrQueue admits a live write: it queues write on the build that owns
// or awaits buildMu and returns true, or takes buildMu's read lock and returns
// false (the caller releases it). A failed TryRLock with the queue closed
// means a short holder (ClearVectorIndex, or a build releasing buildMu), so
// waiting for it is short.
func (s *Service) readLockOrQueue(ctx context.Context, write deferredIndexWrite) (queued bool, err error) {
	for {
		queued, wait, err := s.queueBuildWrite(ctx, write)
		if queued || err != nil {
			return queued, err
		}
		// The identity's lane and reservation keep the order of a stored refresh.
		inOrder := !write.hasStoredRefresh()
		if wait || !s.buildMu.TryRLock() {
			if !wait && s.buildWrites.open.Load() && s.buildDefersWrites() {
				continue
			}
			if inOrder {
				s.rLockBuildInOrder()
			} else {
				s.buildMu.RLock()
			}
			// A write that waited for a build re-decides first use of the vector
			// source under the lock it now owns; a rejected saved source is
			// rebuilt by its population owner before any entry is installed.
			if err := s.prepareVectorMutation(write); err != nil {
				s.buildMu.RUnlock()
				if !errors.Is(err, errVectorSourceNeedsBuild) {
					return false, err
				}
				if err := s.BuildIndexes(s.lifecycleCtx); err != nil {
					return false, err
				}
				continue
			}
			return false, nil
		}
		if inOrder && !s.hasTurn() {
			s.buildMu.RUnlock()
			continue
		}
		return false, nil
	}
}

// buildDefersWrites reports whether live writes are queued during a build:
// the build reads its baseline through a storage snapshot. Index memory
// budgets are enforced at install; payload calls under a budget still wait
// (queueBuildWrite) for the budget's synchronous answer.
func (s *Service) buildDefersWrites() bool {
	return s.buildWrites.deferring.Load()
}

// indexMemoryBudgetConfigured reports whether any index capacity budget is set.
func (s *Service) indexMemoryBudgetConfigured() bool {
	return s.bm25MemoryMaxBytes > 0 || s.vectorMemoryMaxBytes > 0 || s.metadataMemoryMaxBytes > 0
}

// drainBuildWrites installs the operations queued so far. Before the build's
// baseline is installed it installs nothing; an atEnd operation, and
// everything after it, waits for endBuildWrites. Caller owns buildMu (the
// build) and holds no index lock.
func (s *Service) drainBuildWrites() error {
	q := &s.buildWrites
	if !q.open.Load() {
		return nil
	}
	q.mu.Lock()
	n := len(q.writes)
	if !q.populated {
		q.mu.Unlock()
		return nil
	}
	for i, write := range q.writes[:n] {
		if write.atEnd {
			n = i
			break
		}
	}
	writes := q.takeLocked(n)
	q.mu.Unlock()
	return s.applyBuildWrites(writes)
}

// takeLocked removes n payload/admin operations and the stored refreshes before
// the next operation's sequence position. Caller holds q.mu.
func (q *buildWriteQueue) takeLocked(n int) []deferredIndexWrite {
	// atEnd blocks itself and all later identity refreshes as well as payloads.
	cutoff := ^uint64(0)
	if n < len(q.writes) {
		cutoff = q.writes[n].order
	}
	return q.takeBeforeLocked(n, cutoff)
}

// takeBeforeLocked removes n payload/admin operations and the stored refreshes
// ordered before cutoff, in sequence order. Caller holds q.mu.
func (q *buildWriteQueue) takeBeforeLocked(n int, cutoff uint64) []deferredIndexWrite {
	writes := q.writes[:n:n]
	// Copy queue descriptors explicitly; the opaque mutation tokens retain
	// their original service owner rather than cloning serving state.
	remaining := make([]deferredIndexWrite, len(q.writes)-n)
	copy(remaining, q.writes[n:])
	q.writes = remaining
	for key, write := range q.stored {
		if write.order < cutoff {
			writes = append(writes, write)
			delete(q.stored, key)
		}
	}
	if len(q.stored) == 0 {
		q.stored = nil
	}
	if len(writes) > n {
		sort.Slice(writes, func(i, j int) bool { return writes[i].order < writes[j].order })
	}
	for _, write := range writes {
		q.bytes -= write.size
	}
	return writes
}

func (q *buildWriteQueue) appendLocked(write deferredIndexWrite) {
	q.nextOrder++
	write.order = q.nextOrder
	q.writes = append(q.writes, write)
}

// applyBuildWrites installs operations in arrival order. Caller owns buildMu.
func (s *Service) applyBuildWrites(writes []deferredIndexWrite) (resultErr error) {
	for _, write := range writes {
		owed, err := s.applyBuildWrite(write)
		s.doGraphWork(owed)
		resultErr = errors.Join(resultErr, err)
	}
	return resultErr
}

// applyBuildWrite installs one operation through the same bodies the live entry
// points run, and returns the graph work a stored refresh owes: a writer waiting
// for its identity lane must not wait for that. A write its valid hook reports
// superseded is skipped. Caller owns buildMu, exclusively unless the operation
// is a stored refresh.
func (s *Service) applyBuildWrite(write deferredIndexWrite) (owed graphWork, err error) {
	if write.valid != nil && !write.valid() {
		return graphWork{}, nil
	}
	if work := s.population.work; work != nil {
		// Payload callers and ordered settings are not a proof that the
		// captured database projection is unchanged. They still finish
		// in order, but this build cannot certify a later restart.
		work.baseline.SourceStamp = ""
		work.certificate = populationRecord{}
	}
	switch {
	case write.hasStoredRefresh():
		owed, err = s.applyStoredBuildRefresh(write)
	case write.relationship:
		s.updateRelationshipNow(write)
	case write.node != nil:
		install := installPayload
		if write.refresh {
			install = installStored
		}
		err = s.indexNodeOwned(s.LifetimeContext(), write.node, &write.current, install)
	case write.nodeID != "":
		s.removeNodeOwned(storage.NodeID(write.nodeID))
	case write.edge != nil:
		err = s.indexEdgeOwned(write.edge, write.refresh)
	case write.edgeID != "":
		s.removeEdgeOwned(storage.EdgeID(write.edgeID))
	case write.apply != nil:
		write.apply()
		if write.dims {
			s.buildWrites.opApplied()
		}
	}
	if write.afterBuild != nil {
		s.buildWrites.mu.Lock()
		s.buildWrites.afterBuild = append(s.buildWrites.afterBuild, write.afterBuild)
		s.buildWrites.mu.Unlock()
	}
	if write.refresh {
		err = withoutRefusals(err)
	}
	if err != nil {
		s.population.state.Store(populationFailed)
		err = write.replayError(err)
	}
	return owed, err
}

// copyQueuedNode makes a queued node independent of its caller, who may reuse
// any buffer once IndexNode returns: the build reads the queued copy later,
// as the live path read the caller's node before returning. Every value the
// index reads by reference is copied: labels, embedding vectors, and the
// slices and maps inside properties (property vectors) and embedding metadata.
// The struct copy keeps every other field. size is the payload the queue
// retains for it.
func copyQueuedNode(node *storage.Node) (copied *storage.Node, size int) {
	if node == nil {
		return nil, 0
	}
	size = queuedEntryBytes + int(unsafe.Sizeof(*node))
	clone := *node
	clone.Labels = slices.Clone(node.Labels)
	size += 16 * len(node.Labels)
	for _, label := range node.Labels {
		size += len(label)
	}
	clone.Properties = cloneQueuedMapSized(node.Properties, &size)
	clone.EmbedMeta = cloneQueuedMapSized(node.EmbedMeta, &size)
	if node.NamedEmbeddings != nil {
		clone.NamedEmbeddings = make(map[string][]float32, len(node.NamedEmbeddings))
		size += queuedMapBytes(len(node.NamedEmbeddings), 16+24)
		for name, embedding := range node.NamedEmbeddings {
			clone.NamedEmbeddings[name] = slices.Clone(embedding)
			size += len(name) + 4*len(embedding)
		}
	}
	if node.ChunkEmbeddings != nil {
		clone.ChunkEmbeddings = make([][]float32, len(node.ChunkEmbeddings))
		size += 24 * len(node.ChunkEmbeddings)
		for i, embedding := range node.ChunkEmbeddings {
			clone.ChunkEmbeddings[i] = slices.Clone(embedding)
			size += 4 * len(embedding)
		}
	}
	return &clone, size
}

func copyQueuedEdge(edge *storage.Edge) (copied *storage.Edge, size int) {
	if edge == nil {
		return nil, 0
	}
	size = queuedEntryBytes + int(unsafe.Sizeof(*edge))
	clone := *edge
	clone.Properties = cloneQueuedMapSized(edge.Properties, &size)
	return &clone, size
}

// queuedEntryBytes is what the queue counts for an entry besides what it
// copies: the entry itself, twice over for the slice's spare capacity.
const queuedEntryBytes = 2 * int(unsafe.Sizeof(deferredIndexWrite{}))

// queuedMapBytes is what a copied map of entries slots of slotBytes each
// takes on the heap: its header and its slot groups, allocated eight slots
// at a time (one control byte each) and filled to seven of eight. The keys'
// and values' own payload is counted apart.
func queuedMapBytes(entries, slotBytes int) int {
	const header = 48
	if entries == 0 {
		return header
	}
	slots := 8 * ((entries + 6) / 7)
	return header + slots*(slotBytes+1)
}

func cloneQueuedMap(source map[string]any) map[string]any {
	var size int
	return cloneQueuedMapSized(source, &size)
}

func cloneQueuedMapSized(source map[string]any, size *int) map[string]any {
	if source == nil {
		return nil
	}
	copied := make(map[string]any, len(source))
	*size += queuedMapBytes(len(source), 16+16)
	for key, value := range source {
		*size += len(key)
		copied[key] = cloneQueuedValue(value, size)
	}
	return copied
}

// cloneQueuedValue copies every mutable container a property value can hold,
// whatever its type: the deferred apply reads property values in several
// places (BM25 text, property vectors, and the chunk-span fallback, which
// JSON-encodes arbitrary values). Common types take the fast path; any other
// slice, map, array, pointer, interface or struct is copied recursively.
// Scalars and strings are immutable and shared. size accumulates the bytes
// the copy retains, strings included.
func cloneQueuedValue(value any, size *int) any {
	switch v := value.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		*size += 8
		return value
	case string:
		*size += 16 + len(v)
		return value
	case []float32:
		*size += 24 + 4*len(v)
		return slices.Clone(v)
	case []float64:
		*size += 24 + 8*len(v)
		return slices.Clone(v)
	case []string:
		*size += 24 + 16*len(v)
		for _, item := range v {
			*size += len(item)
		}
		return slices.Clone(v)
	case []any:
		*size += 24
		copied := make([]any, len(v))
		for i, item := range v {
			copied[i] = cloneQueuedValue(item, size)
		}
		return copied
	case map[string]any:
		return cloneQueuedMapSized(v, size)
	default:
		return cloneQueuedReflect(reflect.ValueOf(value), size).Interface()
	}
}

// cloneQueuedReflect is cloneQueuedValue for any other type. A struct's
// unexported fields are copied by value, since they cannot be set.
func cloneQueuedReflect(v reflect.Value, size *int) reflect.Value {
	switch v.Kind() {
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		*size += 24 + v.Len()*int(v.Type().Elem().Size())
		copied := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		if queuedScalarKind(v.Type().Elem().Kind()) {
			reflect.Copy(copied, v)
			if v.Type().Elem().Kind() == reflect.String {
				for i := range v.Len() {
					*size += v.Index(i).Len()
				}
			}
			return copied
		}
		for i := range v.Len() {
			copied.Index(i).Set(cloneQueuedReflect(v.Index(i), size))
		}
		return copied
	case reflect.Array:
		copied := reflect.New(v.Type()).Elem()
		copied.Set(v)
		*size += int(v.Type().Size())
		if !queuedScalarKind(v.Type().Elem().Kind()) {
			for i := range v.Len() {
				copied.Index(i).Set(cloneQueuedReflect(v.Index(i), size))
			}
		}
		return copied
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		copied := reflect.MakeMapWithSize(v.Type(), v.Len())
		*size += queuedMapBytes(v.Len(), int(v.Type().Key().Size()+v.Type().Elem().Size()))
		for it := v.MapRange(); it.Next(); {
			copied.SetMapIndex(it.Key(), cloneQueuedReflect(it.Value(), size))
		}
		return copied
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		copied := reflect.New(v.Type().Elem())
		*size += int(v.Type().Elem().Size())
		copied.Elem().Set(cloneQueuedReflect(v.Elem(), size))
		return copied
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		copied := reflect.New(v.Type()).Elem()
		copied.Set(cloneQueuedReflect(v.Elem(), size))
		return copied
	case reflect.Struct:
		copied := reflect.New(v.Type()).Elem()
		copied.Set(v)
		*size += int(v.Type().Size())
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				copied.Field(i).Set(cloneQueuedReflect(v.Field(i), size))
			}
		}
		return copied
	case reflect.String:
		*size += v.Len()
		return v
	default:
		*size += int(v.Type().Size())
		return v
	}
}

func queuedScalarKind(kind reflect.Kind) bool {
	switch kind {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.String:
		return true
	}
	return false
}
