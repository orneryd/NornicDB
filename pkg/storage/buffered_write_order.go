package storage

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// writtenEntities are the entities one write touches, as the write-behind
// order compares them with the buffer (orderAfterBufferedCommits): nodes it
// writes or that its relationships connect, nodes it deletes with their
// relationships, relationships it writes or deletes, and nodes whose stored
// relationships it reads to move their counts to new labels
// (derivePositionalCountDeltasLocked).
type writtenEntities struct {
	nodes        []NodeID
	deletedNodes []NodeID
	edges        []EdgeID
	relabelled   []NodeID
	labelWrites  []nodeLabelWrite
}

// nodeLabelWrite supplies the labels a direct node write will install.
type nodeLabelWrite struct {
	id     NodeID
	labels []string
}

func (e *writtenEntities) node(id NodeID) {
	if id != "" {
		e.nodes = append(e.nodes, id)
	}
}

func (e *writtenEntities) edge(edge *Edge) {
	if edge != nil {
		e.edges = append(e.edges, edge.ID)
		e.node(edge.StartNode)
		e.node(edge.EndNode)
	}
}

// operationEntities collects the write-order footprint directly from the
// same operations that supply the publication keys. Scheduling needs the
// affected identities and endpoints, so it does not build a key slice or
// box each before/after image as a publication fact.
func operationEntities(ctx context.Context, ops []Operation) (writtenEntities, error) {
	var result writtenEntities
	visitor := operationPublicationVisitor{
		node: func(id NodeID, _ *Node, written *Node, _ bool) error {
			result.node(id)
			if written == nil && id != "" {
				result.deletedNodes = append(result.deletedNodes, id)
			}
			return nil
		},
		edge: func(id EdgeID, old, written *Edge, _ bool) error {
			if id != "" {
				result.edges = append(result.edges, id)
				for _, image := range [2]*Edge{old, written} {
					if image != nil {
						result.node(image.StartNode)
						result.node(image.EndNode)
					}
				}
			}
			return nil
		},
		deletedEdge: func(id EdgeID) {
			if id != "" {
				result.edges = append(result.edges, id)
			}
		},
		fact: result.addFact,
	}
	if err := visitOperationPublication(ctx, ops, visitor); err != nil {
		return writtenEntities{}, err
	}
	return result, nil
}

// writeOrderStripes partitions the write-behind order by entity, so writes of
// different entities never wait for each other.
const writeOrderStripes = 1024

var writeOrderSeed = maphash.MakeSeed()

// orderStripeSet is a set of write-order stripes.
type orderStripeSet [writeOrderStripes / 64]uint64

func (s *orderStripeSet) add(id string) {
	if id != "" {
		i := maphash.String(writeOrderSeed, id) % writeOrderStripes
		s[i/64] |= 1 << (i % 64)
	}
}

func (s *orderStripeSet) entities(e writtenEntities) {
	for _, write := range e.labelWrites {
		s.add(string(write.id))
	}
	for _, ids := range [...][]NodeID{e.nodes, e.deletedNodes} {
		for _, id := range ids {
			_, key := endpointEntity(id)
			s.add(key)
		}
	}
	for _, id := range e.edges {
		s.add(string(id))
	}
}

// writeOrder is the write-behind order: per stripe, a commit the buffer
// acknowledges holds it shared while it enters the buffer, and a write that
// commits to Badger itself holds it exclusively until committed. Stripes are
// always taken in ascending order.
type writeOrder [writeOrderStripes]trackedRWMutex

func (o *writeOrder) lockContext(ctx context.Context, s *orderStripeSet, exclusive bool) error {
	var held orderStripeSet
	for word, bitsSet := range s {
		for bitsSet != 0 {
			bit := bitsSet & -bitsSet
			i := word*64 + bits.TrailingZeros64(bitsSet)
			bitsSet &= bitsSet - 1
			var err error
			if exclusive {
				err = o[i].LockContext(ctx)
			} else {
				err = o[i].RLockContext(ctx)
			}
			if err != nil {
				o.unlock(&held, exclusive)
				return err
			}
			held[word] |= bit
		}
	}
	return nil
}

func (o *writeOrder) lockMixedContext(ctx context.Context, s, exclusive *orderStripeSet) error {
	var held orderStripeSet
	for word, bitsSet := range s {
		for bitsSet != 0 {
			bit := bitsSet & -bitsSet
			i := word*64 + bits.TrailingZeros64(bitsSet)
			bitsSet &= bitsSet - 1
			var err error
			if exclusive[word]&bit != 0 {
				err = o[i].LockContext(ctx)
			} else {
				err = o[i].RLockContext(ctx)
			}
			if err != nil {
				o.unlockMixed(&held, exclusive)
				return err
			}
			held[word] |= bit
		}
	}
	return nil
}

func (o *writeOrder) unlockMixed(s, exclusive *orderStripeSet) {
	for word, bitsSet := range s {
		for bitsSet != 0 {
			bit := bitsSet & -bitsSet
			i := word*64 + bits.TrailingZeros64(bitsSet)
			bitsSet &= bitsSet - 1
			if exclusive[word]&bit != 0 {
				o[i].Unlock()
			} else {
				o[i].RUnlock()
			}
		}
	}
}

func (o *writeOrder) unlock(s *orderStripeSet, exclusive bool) {
	for word, bitsSet := range s {
		for bitsSet != 0 {
			i := word*64 + bits.TrailingZeros64(bitsSet)
			bitsSet &= bitsSet - 1
			if exclusive {
				o[i].Unlock()
			} else {
				o[i].RUnlock()
			}
		}
	}
}

// lockHoldHooks, installed by tests, observe the write-order stripes and the
// commit gate each goroutine holds and every delivery to listeners, so that a
// listener running on a goroutine that holds one fails the tests. Nil in
// production.
var lockHoldHooks interface {
	held()
	released()
	delivering()
}

// deliveringToListeners reports a delivery to listeners to lockHoldHooks.
func deliveringToListeners() {
	if lockHoldHooks != nil {
		lockHoldHooks.delivering()
	}
}

// holdsEntities reports whether a generation not yet applied holds a body or
// deletion of one of e's entities, or a relationship of a node e deletes or
// relabels.
func (w *WriteBehindBuffer) holdsEntities(ctx context.Context, e writtenEntities) (bool, error) {
	// The read epoch is odd while any generation is unapplied. Under the
	// caller's exclusive stripes no commit of e's entities is appended in
	// the meantime, so an even epoch means none holds them.
	if w.readEpoch.Load()&1 == 0 {
		return false, nil
	}
	if err := w.mu.RLockContext(ctx); err != nil {
		return false, err
	}
	defer w.mu.RUnlock()
	for _, id := range e.edges {
		if w.entityStateLocked(bufferedEdgeEntity, string(id)).found {
			return true, nil
		}
	}
	for _, ids := range [...][]NodeID{e.nodes, e.deletedNodes} {
		for _, id := range ids {
			kind, key := endpointEntity(id)
			if w.entityStateLocked(kind, key).found {
				return true, nil
			}
		}
	}
	for _, ids := range [...][]NodeID{e.deletedNodes, e.relabelled} {
		for _, id := range ids {
			for _, outgoing := range [...]bool{true, false} {
				// Hold preparation uses the ordering phase lifetime.
				live, touched, _, err := w.edgeAdjacencyOverlayLocked(ctx, id, outgoing)
				if err != nil {
					return false, err
				}
				if len(live) > 0 || len(touched) > 0 {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

// orderHold is the write-order stripes a write holds exclusively
// (orderAfterBufferedCommits), kept on the writer's stack.
type orderHold struct {
	writeRelease[bufferedOrderResources]
}

type bufferedOrderResources struct {
	w       *WriteBehindBuffer
	b       *BadgerEngine
	e       writtenEntities
	stripes orderStripeSet
}

// writeRelease owns terminal write teardown. Resource types retain their own
// idempotence mechanism: entity leases may release authority during publication,
// while reusable stack-held buffer order is armed by its non-nil buffer.
type writeRelease[T entityAuthorityResources | bufferedOrderResources] struct{ resources T }

func (lease *writeRelease[T]) release() {
	switch resource := any(&lease.resources).(type) {
	case *entityAuthorityResources:
		// Select one releaser, then detach arbitration before publication can
		// deliver listeners that reenter this release. The resource's native
		// keys still retire before its ordered notifications.
		// Author: NOR-288 lane (Codex), 2026-10-29.
		release := false
		resource.once.Do(func() { release = true })
		if release {
			resource.releaseKeys()
			resource.ordered.finish()
		}
	case *bufferedOrderResources:
		if resource.w != nil {
			resource.w.order.unlock(&resource.stripes, true)
			resource.w = nil
		}
	}
}

// orderAfterBufferedCommits orders a write that commits to Badger itself (a
// direct engine write, a transaction commit the buffer does not take, a
// suppression rewrite) after every write-behind commit acknowledged before
// it, so that commit's replay can never land over it: h holds the stripes of
// e's entities exclusively until the caller's write has committed and
// reserved its notifications (h.release), so no commit of those entities is
// acknowledged in between, and a generation not yet applied that holds one
// of them is drained first, without delivering its notifications: the
// caller's publication point delivers them once the caller released every
// lock it took. A buffered relationship's commit holds its endpoints'
// stripes, so a node delete also waits for the relationships it cascades to.
// drained reports a drain: those commits landed after any Badger snapshot
// the caller opened before. Without write-behind there is nothing to order.
func (b *BadgerEngine) orderAfterBufferedCommits(ctx context.Context, h *orderHold, e writtenEntities) (drained bool, err error) {
	w := b.writeBehind
	if w == nil {
		return false, nil
	}
	h.resources.stripes.entities(e)
	h.resources.b = b
	if err := w.order.lockContext(ctx, &h.resources.stripes, true); err != nil {
		return false, err
	}
	// Compare labels under the same stripe that excludes new endpoint writes.
	// Only a relabel needs pending adjacency drained before the physical count
	// adjustment; property-only updates keep their existing buffered ordering.
	for _, write := range e.labelWrites {
		before, readErr := b.getNodeProjected(ctx, write.id, []string{}, storedRead)
		if readErr != nil && !errors.Is(readErr, ErrNotFound) {
			w.order.unlock(&h.resources.stripes, true)
			return false, readErr
		}
		if readErr == nil && !sameLabelSet(before.Labels, write.labels) {
			e.relabelled = append(e.relabelled, write.id)
		}
	}
	h.resources.e = e
	held, err := w.holdsEntities(ctx, e)
	if err != nil {
		w.order.unlock(&h.resources.stripes, true)
		return false, err
	}
	if held {
		if err := w.flushContext(ctx, false, true); err != nil {
			w.order.unlock(&h.resources.stripes, true)
			return false, err
		}
		drained = true
	}
	h.resources.w = w
	return drained, nil
}

// orderCovering orders a write after the write-behind commits of e and of
// every node it reaches through stored state (reach, read under the order:
// a relationship's endpoints, the far endpoints of the relationships a node
// delete cascades to). The write reads or writes those nodes' bodies and
// adjacency, so a commit of one replayed while it runs would make it read a
// stale image or fail with a conflict. When reach finds a node the order
// does not hold, the order is taken again with it; the set only grows.
func (b *BadgerEngine) orderCovering(ctx context.Context, h *orderHold, e writtenEntities, reach func() ([]NodeID, error)) error {
	for {
		if _, err := b.orderAfterBufferedCommits(ctx, h, e); err != nil {
			return err
		}
		reached, err := reach()
		if err != nil {
			h.release()
			return err
		}
		grown := false
		for _, id := range reached {
			if id != "" && !slices.Contains(e.nodes, id) && !slices.Contains(e.deletedNodes, id) {
				e.nodes = append(e.nodes, id)
				grown = true
			}
		}
		if !grown {
			return nil
		}
		h.release()
	}
}

// storedEdgeEndpoints reaches the endpoints of edge id's stored image, the
// newest the write-behind buffer holds included; image, when set, receives
// the image read last (nil when there is none).
func (b *BadgerEngine) storedEdgeEndpoints(ctx context.Context, id EdgeID, image **Edge) func() ([]NodeID, error) {
	return func() ([]NodeID, error) {
		edge, err := b.GetStoredEdge(ctx, id)
		if errors.Is(err, ErrNotFound) {
			edge, err = nil, nil
		}
		if image != nil {
			*image = edge
		}
		if err != nil || edge == nil {
			return nil, err
		}
		return []NodeID{edge.StartNode, edge.EndNode}, nil
	}
}

// cascadeEndpoints reaches the endpoints of the relationships node id's
// stored adjacency holds: the ones a delete of it cascades to.
func (b *BadgerEngine) cascadeEndpoints(id NodeID) func() ([]NodeID, error) {
	return func() ([]NodeID, error) {
		var nodes []NodeID
		err := b.withView(func(txn *badger.Txn) error {
			for _, prefix := range [...][]byte{b.outgoingIndexPrefixString(id), b.incomingIndexPrefixString(id)} {
				if prefix == nil {
					continue
				}
				var edges []EdgeID
				it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
				for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
					if num, ok := extractEdgeNumIDFromOutgoingKey(it.Item().Key()); ok {
						if edgeID, ok := b.idDict.lookupEdgeIDByNum(num); ok {
							edges = append(edges, edgeID)
						}
					}
				}
				it.Close()
				for _, edgeID := range edges {
					edge, err := b.loadEdgeForAdjacencyTombstoneInTxn(txn, edgeID)
					if errors.Is(err, ErrNotFound) {
						continue
					}
					if err != nil {
						return err
					}
					nodes = append(nodes, edge.StartNode, edge.EndNode)
				}
			}
			return nil
		})
		return nodes, err
	}
}

// allOrderStripes is every write-order stripe.
var allOrderStripes = func() (s orderStripeSet) {
	for i := range s {
		s[i] = ^uint64(0)
	}
	return s
}()

// lifecycleWrite is a write that replaces or removes stored state wholesale
// (beginLifecycleWrite), kept on the writer's stack.
type lifecycleWrite struct {
	b       *BadgerEngine
	held    *commitNotification
	dropped bool
	// suppressions: it holds suppressionWriteMu, so the end of a deleted
	// entity's stored suppression does not run across it.
	suppressions bool
	// bindingDomain is the property-key binding domain the write admitted
	// with; a change by the time it finishes means stored token meanings were
	// replaced and the identity cut must advance.
	bindingDomain uint64
	// releaseGuard releases a caller's outer admission before notifications.
	releaseGuard func()
}

// beginLifecycleWrite admits a write that replaces or removes stored state
// wholesale: a prefix delete or a restore. It holds the write barrier
// exclusively, so no write is admitted or acknowledged meanwhile, and every
// write-order stripe, so no ordered writer that takes no barrier runs
// either; and it applies every write-behind commit acknowledged before it, so
// none lands over it afterwards. dropped, when set, is the prefix the write
// deletes: a transaction open across it that writes there fails its commit
// (prefixDroppedSince). finish, deferred by the caller, releases everything
// and then delivers the notifications of the drained commits and of the
// write itself, after every lock. If the caller supplies a pre-held guard,
// failed admission and finish both release it before notifying listeners.
func (b *BadgerEngine) beginLifecycleWrite(ctx context.Context, dropped string, releaseGuard func()) (lifecycleWrite, error) {
	l := lifecycleWrite{releaseGuard: releaseGuard}
	if err := b.writeBarrier.LockContext(ctx); err != nil {
		l.completeNotification()
		return lifecycleWrite{}, err
	}
	if err := b.ensureOpen(true); err != nil {
		b.writeBarrier.Unlock()
		l.completeNotification()
		return lifecycleWrite{}, err
	}
	l.b = b
	l.held = b.queueCommitNotification(&commitNotification{})
	if w := b.writeBehind; w != nil {
		if err := w.order.lockContext(ctx, &allOrderStripes, true); err != nil {
			// lockContext already released any partial stripe acquisition.
			b.writeBarrier.Unlock()
			l.completeNotification()
			return lifecycleWrite{}, err
		}
		if err := w.flushContext(ctx, false, false); err != nil {
			l.finish()
			return lifecycleWrite{}, err
		}
	}
	if err := b.suppressionWriteMu.LockContext(ctx); err != nil {
		l.finish()
		return lifecycleWrite{}, err
	}
	l.suppressions = true
	_, l.bindingDomain = b.propKeyDict.walBindingState()
	if dropped != "" {
		b.startPrefixDrop(dropped)
		l.dropped = true
	}
	return l, nil
}

// beginMaintenanceWrite admits a maintenance pass that rewrites stored or
// derived state wholesale (an index rebuild or backfill, a repair, the
// start-up migrations) as a lifecycle write (beginLifecycleWrite). scope
// names the databases the pass touches, nil the whole store. It is the
// pass's only admission: nothing the pass calls takes another.
//
// The pass rewrites state a transaction stages against (numeric IDs, index
// entries): a transaction open across it that writes in its scope fails its
// commit with a retryable conflict, as across a prefix delete
// (prefixDroppedSince).
func (b *BadgerEngine) beginMaintenanceWrite(ctx context.Context, scope []string) (lifecycleWrite, error) {
	l, err := b.beginLifecycleWrite(ctx, "", nil)
	if err != nil {
		return l, err
	}
	if len(scope) == 0 {
		if err := b.pendingNamespaceConflict(""); err != nil {
			l.finish()
			return lifecycleWrite{}, err
		}
	} else {
		for _, namespace := range scope {
			if err := b.pendingNamespaceConflict(namespace); err != nil {
				l.finish()
				return lifecycleWrite{}, err
			}
		}
	}
	rewritten := ""
	if len(scope) == 1 {
		rewritten = scope[0] + ":"
	}
	b.startPrefixDrop(rewritten)
	l.dropped = true
	return l, nil
}

func (l lifecycleWrite) finish() {
	if l.b == nil {
		return
	}
	if l.dropped {
		// Finish the dictionary-retirement cut before making the sequence
		// stable: older snapshots must resolve persisted identities, newer views
		// may reuse the current immutable string bindings. Only a write that
		// changed existing token meanings retires anything; a maintenance pass
		// that rewrites indexes or derived state leaves every stored body's
		// bindings in force, so it must not invalidate those views.
		if _, domain := l.b.propKeyDict.walBindingState(); domain != l.bindingDomain {
			l.b.prefixDrops.identityCut.Store(l.b.db.oracle.published.Load() + 1)
		}
		l.b.prefixDrops.seq.Add(1)
	}
	if l.suppressions {
		l.b.suppressionWriteMu.Unlock()
	}
	if w := l.b.writeBehind; w != nil {
		w.order.unlock(&allOrderStripes, true)
	}
	l.b.writeBarrier.Unlock()
	l.completeNotification()
}

func (l lifecycleWrite) completeNotification() {
	if l.releaseGuard != nil {
		l.releaseGuard()
	}
	if l.b != nil {
		l.b.completeCommitNotification(l.held)
	}
}

// prefixDrops records the prefix deletes (beginLifecycleWrite): per prefix,
// the lifecycle sequence its latest delete started at. lifecycleSeq advances
// when a delete starts and again when it ends, so it is odd while one runs.
type prefixDrops struct {
	pendingCount atomic.Int64
	pending      map[string]*namespaceDropIntent
	mu           sync.Mutex
	seq          atomic.Uint64
	identityCut  atomic.Uint64
	start        map[string]uint64
}

// startPrefixDrop starts a delete of prefix; the caller holds the write
// barrier exclusively, and its finish ends the delete before releasing it.
func (b *BadgerEngine) startPrefixDrop(prefix string) {
	b.prefixDrops.mu.Lock()
	if b.prefixDrops.start == nil {
		b.prefixDrops.start = make(map[string]uint64)
	}
	b.prefixDrops.start[prefix] = b.prefixDrops.seq.Add(1)
	b.prefixDrops.mu.Unlock()
}

// prefixDroppedSince reports whether a delete of a prefix overlapping
// namespace, or a maintenance pass over it (beginMaintenanceWrite), started
// after a transaction began at lifecycle sequence begin, or was running then:
// the transaction staged its writes against state that delete removed or that
// pass rewrote (and encoded them with dictionaries it dropped or changed).
func (b *BadgerEngine) prefixDroppedSince(begin uint64, namespace string) bool {
	if namespace == "" || b.prefixDrops.seq.Load() == begin {
		return false
	}
	b.prefixDrops.mu.Lock()
	defer b.prefixDrops.mu.Unlock()
	ns := namespace + ":"
	for prefix, start := range b.prefixDrops.start {
		if start+(begin&1) > begin && (strings.HasPrefix(ns, prefix) || strings.HasPrefix(prefix, ns)) {
			return true
		}
	}
	return false
}

// bufferedWriteConflictLocked validates every competing acknowledged write,
// including updates whose MVCC heads have not reached Badger yet. Otherwise
// two stale implicit writers can both be acknowledged and the later full image
// silently discards the earlier writer's properties or counter increment.
func (tx *BadgerTransaction) bufferedWriteConflictLocked(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w := tx.engine.writeBehind
	if w == nil || len(tx.operations) == 0 || w.readEpoch.Load()&1 == 0 {
		return ctx.Err()
	}
	var nodes map[NodeID]struct{}
	var edges map[EdgeID]struct{}
	written := func(ctx context.Context) error {
		var cancel bulkReadCancellation
		nodes, edges = make(map[NodeID]struct{}), make(map[EdgeID]struct{})
		for i := range tx.operations {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			op := &tx.operations[i]
			switch op.Type {
			case OpCreateNode, OpUpdateNode, OpDeleteNode, OpUpdateEmbedding:
				// A node written on its latest committed image under its write
				// lock follows every acknowledged write of it.
				if !tx.readsLatestLocked(bufferedNodeEntity, string(op.NodeID)) {
					nodes[op.NodeID] = struct{}{}
				}
				for _, id := range op.DeletedEdgeIDs {
					if err := cancel.check(ctx); err != nil {
						return err
					}
					edges[id] = struct{}{}
				}
			case OpCreateEdge, OpUpdateEdge:
				if _, deleted := tx.deletedEdges[op.EdgeID]; !deleted && !tx.readsLatestLocked(bufferedEdgeEntity, string(op.EdgeID)) {
					edges[op.EdgeID] = struct{}{}
				}
			case OpDeleteEdge:
				if !tx.readsLatestLocked(bufferedEdgeEntity, string(op.EdgeID)) {
					edges[op.EdgeID] = struct{}{}
				}
			}
		}
		return ctx.Err()
	}
	var node NodeID
	var edge EdgeID
	var version MVCCVersion
	err := w.commitsAfterBegin(ctx, tx.beginPresence, func(ctx context.Context, v MVCCVersion, ops []Operation) (bool, error) {
		if nodes == nil {
			if err := written(ctx); err != nil {
				return false, err
			}
		}
		var cancel bulkReadCancellation
		for j := range ops {
			if err := cancel.check(ctx); err != nil {
				return false, err
			}
			op := &ops[j]
			switch op.Type {
			case OpCreateNode, OpUpdateNode, OpUpdateEmbedding, OpDeleteNode:
				if _, ok := nodes[op.NodeID]; ok {
					node, version = op.NodeID, v
					return false, nil
				}
				for _, id := range op.DeletedEdgeIDs {
					if err := cancel.check(ctx); err != nil {
						return false, err
					}
					if _, ok := edges[id]; ok {
						edge, version = id, v
						return false, nil
					}
				}
			case OpCreateEdge, OpUpdateEdge, OpDeleteEdge:
				if _, ok := edges[op.EdgeID]; ok {
					edge, version = op.EdgeID, v
					return false, nil
				}
			}
		}
		return true, ctx.Err()
	})
	if err != nil {
		return err
	}
	switch {
	case node != "":
		return localizedError(localization.StorageTransactionNodeChangedDetailed(string(node), version.String(), tx.readTS.String()), ErrConflict)
	case edge != "":
		return localizedError(localization.StorageTransactionEdgeChanged(string(edge)), ErrConflict)
	}
	return ctx.Err()
}

// errEndpointChanged fails a commit validated before a commit of a
// relationship's endpoint, or of a deleted node's relationships, that landed
// ahead of it.
var errEndpointChanged = fmt.Errorf("%w: a relationship endpoint changed before commit", ErrConflict)

// revalidatesEndpoints is the one decision whether a commit re-checks its
// relationship endpoints, for every commit branch (buffered revalidation and
// the direct conflict check). An accepted application is never re-admitted:
// its endpoints were validated before the durable decision.
// Author: NOR-288 lane (Claude), 2026-10-30.
func (tx *BadgerTransaction) revalidatesEndpoints() bool { return !tx.acceptedApplication }

// revalidateEndpointsBeforeDecisionLocked is a prepared commit's one
// buffered-aware endpoint check, before its durable decision. It runs under
// the write-order stripes, as at publication; the entity authority the commit
// already holds covers its endpoints, so no commit of an endpoint is
// acknowledged between this check and the decision, and every one
// acknowledged before it is visible here. Author: NOR-288 lane (Claude), 2026-10-31.
func (tx *BadgerTransaction) revalidateEndpointsBeforeDecisionLocked(ctx context.Context) error {
	if !tx.engine.writeBehindEnabled() {
		return nil
	}
	entities, err := operationEntities(ctx, tx.operations)
	if err != nil {
		return err
	}
	var stripes, deletions orderStripeSet
	stripes.entities(entities)
	for _, id := range entities.deletedNodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		deletions.add(string(id))
	}
	if err := tx.engine.writeBehind.order.lockMixedContext(ctx, &stripes, &deletions); err != nil {
		return err
	}
	defer tx.engine.writeBehind.order.unlockMixed(&stripes, &deletions)
	if err := tx.revalidateEndpointsLocked(ctx); err != nil {
		return err
	}
	tx.endpointsDecided = true
	return nil
}

// revalidateEndpointsLocked checks tx's final graph against the latest
// state, buffered commits included: every relationship tx leaves still has
// both endpoints, and no node tx deletes has a relationship its cascade
// missed. A transaction validates these when it stages them; a commit of the
// other side acknowledged or committed after that would otherwise leave a
// relationship without its endpoint. Only the final image counts: a body tx
// replaced, or a relationship it moved away from a node it deletes, is not
// checked. The caller holds the stripes of tx's entities, a deleted node's
// exclusively, so neither side changes meanwhile.
func (tx *BadgerTransaction) revalidateEndpointsLocked(ctx context.Context) error {
	if !tx.revalidatesEndpoints() || tx.endpointsDecided || len(tx.pendingEdges) == 0 && len(tx.deletedNodes) == 0 {
		return nil
	}
	var checked map[NodeID]struct{}
	var endpoints []NodeID
	for _, edge := range tx.pendingEdges {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, id := range [...]NodeID{edge.StartNode, edge.EndNode} {
			if rel, ok := physicalEndpointEdge(id); ok {
				present, err := tx.endpointEdgePresent(ctx, rel)
				if err != nil {
					return err
				}
				if !present {
					return errEndpointChanged
				}
				continue
			}
			if _, deleted := tx.deletedNodes[id]; deleted {
				return errEndpointChanged
			}
			if _, staged := tx.pendingNodes[id]; staged {
				continue
			}
			if _, done := checked[id]; done {
				continue
			}
			if checked == nil {
				checked = make(map[NodeID]struct{})
			}
			checked[id] = struct{}{}
			endpoints = append(endpoints, id)
		}
	}
	if err := tx.engine.requireStoredNodeBodies(ctx, endpoints); errors.Is(err, ErrNotFound) {
		return errEndpointChanged
	} else if err != nil {
		return err
	}
	// Endpoint preparation retains its phase lifetime for committed adjacency.
	for id := range tx.deletedNodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		incident, err := tx.engine.ReadStoredAdjacentEdges(ctx, AdjacentEdgeRead{Direction: AdjacentBoth, Node: id})
		if err != nil {
			return err
		}
		for _, edge := range incident {
			if _, deleted := tx.deletedEdges[edge.ID]; deleted {
				continue
			}
			if moved := tx.pendingEdges[edge.ID]; moved != nil && moved.StartNode != id && moved.EndNode != id {
				continue
			}
			return errEndpointChanged
		}
	}
	return nil
}
