package storage

// Rotating write-behind commit buffer.
//
// The buffer sits at the single choke point where committed autocommit
// transactions land (BadgerTransaction.Commit). Committed statement state is
// appended to the active generation and acknowledged immediately; when the
// flush interval elapses or a size threshold is crossed, the active
// generation is atomically rotated out to a fresh one and the drained
// generation is replayed into the underlying engine by one background
// flusher. Writers only ever append to the active generation under a short
// lock, so they never wait for the flush.

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/hbdb/writebehind"
	"github.com/orneryd/nornicdb/pkg/memory"
)

// BufferedOpKind identifies one committed mutation kind: a node image, an
// edge image, or a raw delete key.
type BufferedOpKind uint8

const (
	// BufferedOpNode admits a node image in BufferedMutation.Node.
	BufferedOpNode BufferedOpKind = iota
	// BufferedOpEdge admits an edge image in BufferedMutation.Edge.
	BufferedOpEdge
	// BufferedOpDelete admits a raw delete key in BufferedMutation.ID.
	BufferedOpDelete
)

// BufferedMutation is one transient committed mutation submitted to Append.
// Append derives ID from the payload of a node or edge request, so a caller
// sets the payload matching Kind and leaves ID empty; a delete request sets
// only ID. It is a request value, not the generation replay record: the
// replay log keeps its own private bufferedMutation entries.
type BufferedMutation struct {
	Kind BufferedOpKind
	ID   string // node or edge ID derived by Append, or the raw delete key
	Node *Node  // payload for BufferedOpNode
	Edge *Edge  // payload for BufferedOpEdge
}

// bufferedMutation is one ordered entry of the generation replay log.
type bufferedMutation struct {
	kind BufferedOpKind
	id   string // node or edge ID, or the raw delete key
	node *Node  // payload for BufferedOpNode
	edge *Edge  // payload for BufferedOpEdge
}

// bufferedCommit is one committed statement captured at BadgerTransaction
// commit for background replay: its ordered physical operations, raw KV
// writes/deletes, namespace, and staged ID-counter high-water marks.
type bufferedCommit struct {
	logicalTxID string        // Stable accepted lineage, empty for historical native records.
	memoryLease *memory.Lease // Retained until this generation is retired.
	recovered   bool          // WAL operations require authoritative binary-body hydration before publication.
	namespace   string
	txID        string // transaction ID, used for the WAL buffered-commit payload and flush marker
	ops         []Operation
	writes      map[string][]byte
	deletes     map[string]bool

	// version is the MVCC version allocated at ACK time. The DB-local
	// sequence counter orders the commit's history exactly where it
	// happened: a transaction that began after the ACK sees this
	// version, so flushes landing later never look "newer" than reads
	// pinned after the commit.
	version MVCCVersion

	counterNodeMax, counterEdgeMax uint64
	hasCounters                    bool

	// idEntries are the ID dictionary entries this commit wrote while they
	// were pending; replay clears their mark once their keys are durable.
	// Nil for commits recovered from the WAL, whose entries load as stored.
	idEntries *txnCounterState
	// walIDs is present only while the originating transaction captures its
	// WAL record; buffered replay does not retain or consult the source owner.
	walIDs *idDictionary
	// numericBindings belongs to a recovered record and resolves its source
	// numeric IDs against the receiving store before physical replay.
	numericBindings []byte

	// propKeyDrain carries the property-key dictionary tokens staged by this
	// commit; they persist out-of-transaction at replay, as the normal
	// commit path does.
	propKeyDrain propKeyTxnDrain

	// Derived-count deltas the sync commit path would have applied right
	// after the Badger commit. Replay merges them across the generation and
	// applies them once, under the same count locks, instead of rebuilding
	// authoritative counts per generation (O(dataset) per drain).
	labelDeltas         map[namespaceLabel]int64
	edgeTypeDeltas      map[namespaceEdgeType]int64
	edgeTypeLabelDeltas map[edgeTypeLabelDelta]int64
}

// abandon gives back what a commit that never reached the buffer had taken: its
// dictionary entries, except those another transaction adopted, and its memory.
func (c *bufferedCommit) abandon(b *BadgerEngine) {
	b.idDict.abandonPending(c.idEntries)
	if c.idEntries != nil {
		clear(c.idEntries.nodes)
		clear(c.idEntries.edges)
		clear(c.idEntries.claims)
		c.idEntries.nodes, c.idEntries.edges, c.idEntries.claims = nil, nil, nil
	}
	if c.memoryLease != nil {
		c.memoryLease.Release()
	}
}

// CommitBuffer is one generation of buffered committed writes. It is
// append-only while active and read-only while draining.
type CommitBuffer struct {
	readScopes map[string]struct{}
	commits    []bufferedCommit

	nodes   map[NodeID]*Node
	edges   map[EdgeID]*Edge
	deletes map[string]bufferedEntityKind // legacy generic deletion masks only
	order   []bufferedMutation

	nodesByLabel map[string][]NodeID
	edgesByType  map[string][]EdgeID

	// Adjacency overlay indexes: live buffered edges by endpoint node, and
	// the generation's deleted edge IDs so committed adjacency scans can
	// suppress rows the buffer hides (PR #1043 read-overlay parity).
	outgoing, incoming bufferedAdjacencyIndex
	deletedEdgeIDs     map[EdgeID]struct{}

	// deletedNodeIDs mirrors deletedEdgeIDs so prefix-scoped node counters
	// can fold the buffered delete set into scan fallbacks.
	deletedNodeIDs map[NodeID]struct{}

	// edgeCreateCount / edgeDeleteCount feed the buffered total edge-count
	// delta (creates minus deletes) the engine's EdgeCount readers overlay.
	// Cardinality deltas exclude updates and are independent of entity overlays.
	totalCounts     bufferedCardinalityDeltas
	edgeCreateCount int
	edgeDeleteCount int

	// labelSeen / typeSeen make overlay index inserts O(1): without them,
	// every op would scan the label's/type's accumulated ID slice for
	// duplicates (O(n²) per generation, string compares on hot paths).
	labelSeen map[labelSeenKey]struct{}
	typeSeen  map[typeSeenKey]struct{}

	// ops counts the buffered mutations this generation carries; the
	// adaptive sizer uses it to measure drain throughput.
	ops int

	applied atomic.Bool
	// All counters publish before entity-cache callbacks finish.
	// Retire only their overlay at that boundary; entity overlays remain live.
	countsApplied atomic.Bool
	draining      atomic.Bool // claims the single flusher slot for this generation

	// retired guards the buffer's pending-node index retirement: a
	// generation that reached the applied state retires its nodes from the
	// index exactly once, whichever drain path reaches it first.
	retired        atomic.Bool
	beginPins      atomic.Int64
	queueRetired   atomic.Bool
	leasesReleased atomic.Bool

	// settled is closed once the generation is applied and its
	// notifications are delivered, or handed to the caller that drained it
	// without dispatching (Settled).
	settled    chan struct{}
	settleOnce sync.Once
}

type labelSeenKey struct {
	label string
	id    NodeID
}

type typeSeenKey struct {
	edgeType string
	id       EdgeID
}

func newCommitBuffer() *CommitBuffer {
	return &CommitBuffer{
		settled:        make(chan struct{}),
		nodes:          make(map[NodeID]*Node),
		edges:          make(map[EdgeID]*Edge),
		deletes:        make(map[string]bufferedEntityKind),
		nodesByLabel:   make(map[string][]NodeID),
		edgesByType:    make(map[string][]EdgeID),
		labelSeen:      make(map[labelSeenKey]struct{}),
		typeSeen:       make(map[typeSeenKey]struct{}),
		deletedEdgeIDs: make(map[EdgeID]struct{}),
		deletedNodeIDs: make(map[NodeID]struct{}),
	}
}

// Keep a separate index per direction. A self-loop touches both directions at
// one node, and a replacement can switch an endpoint's direction before flush.
type bufferedAdjacencyIndex map[NodeID]bufferedEdgeIDs

type bufferedEdgeIDs struct {
	ids  []EdgeID
	seen map[EdgeID]struct{}
}

func (a *bufferedAdjacencyIndex) add(node NodeID, id EdgeID, repeated bool) {
	if node == "" {
		return
	}
	if *a == nil {
		*a = make(bufferedAdjacencyIndex)
	}
	group := (*a)[node]
	// A new edge cannot already be in this generation. Build membership
	// only for endpoints revisited by an update, including its prior body.
	if repeated && group.seen == nil && len(group.ids) > 0 {
		group.seen = make(map[EdgeID]struct{}, len(group.ids))
		for _, prior := range group.ids {
			group.seen[prior] = struct{}{}
		}
		(*a)[node] = group
	}
	if group.seen != nil {
		if _, found := group.seen[id]; found {
			return
		}
		group.seen[id] = struct{}{}
	}
	group.ids = append(group.ids, id)
	(*a)[node] = group
}

func (b *CommitBuffer) adjacencyIDs(node NodeID, outgoing bool) []EdgeID {
	if outgoing {
		return b.outgoing[node].ids
	}
	return b.incoming[node].ids
}

// Mutations returns the generation's replay log in append order.
func (b *CommitBuffer) Mutations() []bufferedMutation {
	return b.order
}

// Commits returns the generation's buffered commits in append order.
func (b *CommitBuffer) Commits() []bufferedCommit {
	return b.commits
}

// AddCommit appends one committed statement and folds its operations into
// the read overlay. The caller must hand over ownership of the payload. The
// overlay stores the same node/edge pointers as the replay log: nothing
// mutates them after the ACK (replay encodes read-only and copies before
// normalizing; the engine's overlay reads copy before returning), so no
// second copy is paid per operation.
func (b *CommitBuffer) AddCommit(c bufferedCommit) {
	b.commits = append(b.commits, c)
	for index, op := range c.ops {
		visitOperationTotalCounts(op, b.totalCounts.add)
		switch op.Type {
		case OpCreateNode, OpUpdateNode:
			if op.Node != nil && op.Node.ID != "" {
				if c.version.CommitSequence != 0 {
					state := op.Node.runtimeState()
					state.embeddingRevision = EmbeddingBodyRevision{bufferedSequence: c.version.CommitSequence}
					op.Node.setRuntimeState(state)
				}
				b.clearEntityDeletion(bufferedNodeEntity, string(op.Node.ID))
				b.nodes[op.Node.ID] = op.Node
				b.indexNodeLabels(op.Node.ID, op.Node.Labels)
				if op.OldNode != nil {
					// Removing a label must shadow its durable membership and
					// any older generation, just as deleting the node does.
					b.indexNodeLabels(op.Node.ID, op.OldNode.Labels)
				}
			}
		case OpDeleteNode:
			// The acknowledged index frame already owns these predecessors.
			// Buffered materialization reads adjacency/history from its
			// own physical view, so the generation keeps just the IDs.
			if op.cascadeEdges != nil {
				c.ops[index].cascadeEdges = nil
			}
			b.deletedNodeIDs[op.NodeID] = struct{}{}
			// DETACH DELETE tombstones the node's relationships too. Fold
			// them into the generation's delete set so the overlay hides
			// the committed rows immediately and later buffered batches
			// that still see them through the adjacency index do not
			// delete (and count) them a second time.
			for _, edgeID := range op.DeletedEdgeIDs {
				if edgeID != "" {
					b.deletedEdgeIDs[edgeID] = struct{}{}
					b.edgeDeleteCount++
				}
			}
			if op.OldNode != nil {
				// Mark the deleted node's labels as touched so scan overlays
				// drop the committed row too, not just the buffered one.
				b.indexNodeLabels(op.NodeID, op.OldNode.Labels)
			}
		case OpCreateEdge, OpUpdateEdge:
			if op.Edge != nil && op.Edge.ID != "" {
				b.clearEntityDeletion(bufferedEdgeEntity, string(op.Edge.ID))
				b.indexEdgeAdjacency(op.Edge)
				b.edges[op.Edge.ID] = op.Edge
				key := typeSeenKey{edgeType: op.Edge.Type, id: op.Edge.ID}
				if _, seen := b.typeSeen[key]; !seen {
					b.typeSeen[key] = struct{}{}
					b.edgesByType[op.Edge.Type] = append(b.edgesByType[op.Edge.Type], op.Edge.ID)
				}
				if op.OldEdge != nil && op.OldEdge.ID == op.Edge.ID {
					// Moving a relationship must shadow its durable adjacency
					// at the endpoints it left, just as deleting it does: a
					// read or a node delete's cascade there must not meet it.
					b.indexEdgeAdjacency(op.OldEdge)
				}
				if op.Type == OpCreateEdge && !op.ReplacesExisting {
					b.edgeCreateCount++
				}
			}
		case OpDeleteEdge:
			b.deletedEdgeIDs[op.EdgeID] = struct{}{}
			b.edgeDeleteCount++
			if op.OldEdge != nil && op.OldEdge.Type != "" {
				key := typeSeenKey{edgeType: op.OldEdge.Type, id: op.EdgeID}
				if _, seen := b.typeSeen[key]; !seen {
					b.typeSeen[key] = struct{}{}
					b.edgesByType[op.OldEdge.Type] = append(b.edgesByType[op.OldEdge.Type], op.EdgeID)
				}
			}
		}
	}
}

// IsApplied reports whether this generation has been replayed into the
// underlying engine.
func (b *CommitBuffer) IsApplied() bool {
	return b.applied.Load()
}

// claimDrain atomically claims this generation for a single flusher. It
// returns false when another flusher is already applying it.
func (b *CommitBuffer) claimDrain() bool {
	return b.draining.CompareAndSwap(false, true)
}

// releaseDrain lets a failed apply be retried on a later cycle.
func (b *CommitBuffer) releaseDrain() {
	b.draining.Store(false)
}

func (b *CommitBuffer) markApplied() {
	b.applied.Store(true)
}

// Settled is closed once the generation is applied and its notifications
// are delivered (or, for a drain that does not dispatch, handed to the
// caller that drained it): a waiter that needs the generation's listeners
// to have run before it continues waits on it, not on IsApplied.
func (b *CommitBuffer) Settled() <-chan struct{} {
	return b.settled
}

func (b *CommitBuffer) settle() {
	if b.settled != nil {
		b.settleOnce.Do(func() { close(b.settled) })
	}
}

func (b *CommitBuffer) addNode(n *Node) {
	if n == nil || n.ID == "" {
		return
	}
	if _, exists := b.nodes[n.ID]; !exists {
		b.totalCounts.add(string(n.ID), false, 1)
	}
	copyNode := *n
	b.clearEntityDeletion(bufferedNodeEntity, string(n.ID))
	b.nodes[n.ID] = &copyNode
	b.order = append(b.order, bufferedMutation{kind: BufferedOpNode, id: string(n.ID), node: &copyNode})
	b.indexNodeLabels(n.ID, n.Labels)
}

// indexNodeLabels records every membership a generation touches. The latest
// body decides whether that membership is still live when readers merge it.
func (b *CommitBuffer) indexNodeLabels(id NodeID, labels []string) {
	for _, label := range labels {
		key := labelSeenKey{label: label, id: id}
		if _, seen := b.labelSeen[key]; !seen {
			b.labelSeen[key] = struct{}{}
			b.nodesByLabel[label] = append(b.nodesByLabel[label], id)
		}
	}
}

func (b *CommitBuffer) addEdge(e *Edge) {
	if e == nil || e.ID == "" {
		return
	}
	if _, exists := b.edges[e.ID]; !exists {
		b.totalCounts.add(string(e.ID), true, 1)
	}
	copyEdge := *e
	b.clearEntityDeletion(bufferedEdgeEntity, string(e.ID))
	b.indexEdgeAdjacency(&copyEdge)
	b.edges[e.ID] = &copyEdge
	b.order = append(b.order, bufferedMutation{kind: BufferedOpEdge, id: string(e.ID), edge: &copyEdge})
	b.edgesByType[e.Type] = append(b.edgesByType[e.Type], e.ID)
	b.edgeCreateCount++
}

func (b *CommitBuffer) indexEdgeAdjacency(e *Edge) {
	prev := b.edges[e.ID]
	if prev == nil || prev.StartNode != e.StartNode {
		b.outgoing.add(e.StartNode, e.ID, prev != nil)
	}
	if prev == nil || prev.EndNode != e.EndNode {
		b.incoming.add(e.EndNode, e.ID, prev != nil)
	}
}

func (b *CommitBuffer) addDelete(key string) {
	if key == "" {
		return
	}
	b.deletes[key] = bufferedNodeEntity | bufferedEdgeEntity
	b.order = append(b.order, bufferedMutation{kind: BufferedOpDelete, id: key})
}

// getNode resolves the latest buffered state for id in this generation.
// Returns (value, found, deleted). found is false when this generation has
// no entry for id.
func (b *CommitBuffer) getNode(id NodeID) (*Node, bool, bool) {
	state := b.entityState(bufferedNodeEntity, string(id))
	return state.node, state.found, state.deleted
}

// getEdge resolves the latest buffered state for id in this generation.
func (b *CommitBuffer) getEdge(id EdgeID) (*Edge, bool, bool) {
	state := b.entityState(bufferedEdgeEntity, string(id))
	return state.edge, state.found, state.deleted
}

// WriteBehindBuffer holds the active generation and FIFO draining
// generations. Apply is injected so the replay destination (Badger) stays a
// detail of the caller.
type WriteBehindBuffer struct {
	mu                  contextRWMutex
	beginPresenceMu     sync.Mutex
	beginPresences      *transactionBeginPresence
	beginPresenceClosed bool
	// order orders the writes that commit to Badger themselves after the
	// commits acknowledged before them (orderAfterBufferedCommits).
	order      writeOrder
	readScopes sync.Map
	// readEpoch grows with every commit that enters the buffer and every
	// generation that leaves it. It is odd exactly while the buffer holds one.
	// Both change under mu only, so generations that retire at the same time do
	// so one after the other, and each finds the buffer as the last one left it.
	readEpoch    atomic.Uint64
	readTracking bool
	// bypass counts the backups that are taking their moment (takeBackupMoment).
	// Until they have it, new commits go to Badger directly: otherwise busy
	// writers could fill the buffer before every attempt.
	bypass   atomic.Int32
	queue    writebehind.Queue[*CommitBuffer]
	apply    func(*CommitBuffer) error
	dispatch func()

	// pendingIndex is the buffer's pending-node index, built lazily the
	// first time an attached schema tracks (label, property) pairs: schema
	// property-index lookups merge it in (pendingWriteSource), so buffered
	// but unflushed nodes answer index seeks exactly like committed ones.
	// Guarded by mu.
	pendingIndex *pendingNodeIndex
	// trackedPairs is the set of (label, property) pairs an attached
	// schema indexes by value; the pending index rebuilds from it when it
	// has been released empty. Guarded by mu.
	trackedPairs []nodePropertyKey
}

// defaultWriteBehindMinDelay floors the adaptive flush delay: rotating
// faster than this buys nothing and multiplies per-flush fixed costs.
const defaultWriteBehindMinDelay = 5 * time.Millisecond

// defaultWriteBehindMaxDelay caps the adaptive flush delay: the durability
// loss window and unflushed memory stay bounded even if drains slow down.
// 1s matches the flush cadence of Redis AOF (appendfsync everysec), MySQL
// InnoDB (innodb_flush_log_at_timeout=1s) and the documented 5ms-1s clamp;
// it is far below Cassandra's 10s periodic commit-log sync, keeping the loss
// window conservative.
const defaultWriteBehindMaxDelay = 1 * time.Second

// NewWriteBehindBuffer builds a buffer whose rotation delay and generation
// size adapt to measured drain latency and throughput: after every
// successful drain the delay moves toward the drain duration (clamped to
// [minDelay, maxDelay]; the zero sentinels select the defaults) and the size
// threshold tracks throughput × delay. maxOps is the manual generation cap;
// the sentinel 0 selects auto sizing against an internal default cap. apply
// replays a drained generation into the underlying engine.
func NewWriteBehindBuffer(interval time.Duration, maxOps int, apply func(*CommitBuffer) error) *WriteBehindBuffer {
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	w := &WriteBehindBuffer{readTracking: true, apply: apply}
	w.initQueue(newCommitBuffer(), nil, interval, maxOps)
	w.queue.Start()
	return w
}

func (w *WriteBehindBuffer) initQueue(active *CommitBuffer, sealed []*CommitBuffer, interval time.Duration, maxOps int) {
	hooks := writebehind.Hooks[*CommitBuffer]{
		New:  newCommitBuffer,
		Seal: func(g *CommitBuffer, ops int) { g.ops = ops },
		Apply: func(g *CommitBuffer) (int, error) {
			if w.apply == nil {
				return 0, nil
			}
			return g.ops, w.apply(g)
		},
		Dispatch: func() {
			w.mu.RLock()
			deliver := w.dispatch
			w.mu.RUnlock()
			if deliver != nil {
				deliver()
			}
		},
		IsApplied:   (*CommitBuffer).IsApplied,
		Claimed:     func(g *CommitBuffer) bool { return g.draining.Load() },
		Claim:       (*CommitBuffer).claimDrain,
		Release:     (*CommitBuffer).releaseDrain,
		MarkApplied: (*CommitBuffer).markApplied,
		Retire:      w.removeDrained,
		Settle:      (*CommitBuffer).settle,
		ObserveWait: func(ctx context.Context) { observeWriteAdmissionWait(w, ctx) },
	}
	w.queue.Init(&w.mu, hooks, active, sealed, interval, defaultWriteBehindMinDelay, defaultWriteBehindMaxDelay, maxOps)
}

// SetDelayBounds overrides the adaptive delay clamp. Zero keeps the existing bound.
func (w *WriteBehindBuffer) SetDelayBounds(minDelay, maxDelay time.Duration) {
	w.queue.SetDelayBounds(minDelay, maxDelay)
}

// namesScope reports whether the mutation names a read scope. A nil node or
// edge payload is admitted without one; every delete names its raw key, the
// empty key included.
func (m BufferedMutation) namesScope() bool {
	switch m.Kind {
	case BufferedOpNode:
		return m.Node != nil
	case BufferedOpEdge:
		return m.Edge != nil
	}
	return true
}

// validate rejects a mutation whose Kind and payload fields cannot describe
// a buffered operation. Append calls it before copying a payload or taking
// the buffer lock, so an invalid request leaves the overlay, the read epoch
// and the operation count untouched.
func (m BufferedMutation) validate() error {
	switch m.Kind {
	case BufferedOpNode:
		if m.Edge != nil {
			return fmt.Errorf("append buffered node: unexpected edge payload: %w", ErrInvalidData)
		}
	case BufferedOpEdge:
		if m.Node != nil {
			return fmt.Errorf("append buffered edge: unexpected node payload: %w", ErrInvalidData)
		}
	case BufferedOpDelete:
		if m.Node != nil || m.Edge != nil {
			return fmt.Errorf("append buffered delete: unexpected node or edge payload: %w", ErrInvalidData)
		}
	default:
		return fmt.Errorf("append buffered mutation: unknown kind %d: %w", m.Kind, ErrInvalidData)
	}
	return nil
}

// Append appends one committed mutation to the active generation.
//
// Append owns its input: a node or edge payload is deep-copied before the
// lock, so a caller may keep using, or drop, the value it passed and the
// buffered overlay keeps the image it acknowledged. A node or edge request
// derives ID from its payload. A nil node or edge payload names no read scope
// and leaves the overlay unchanged, but it is still one admitted operation and
// still counts toward the rotation threshold. A delete names its raw key and
// touches no entity body. The read epoch, read scopes, size accounting,
// rotation decision and rotation signal happen once here for every kind.
//
// Append returns ErrInvalidData for an unknown Kind or for payload fields that
// do not match Kind, without changing the buffer.
func (w *WriteBehindBuffer) Append(m BufferedMutation) error {
	if err := m.validate(); err != nil {
		return err
	}
	switch m.Kind {
	case BufferedOpNode:
		m.Node = copyNode(m.Node)
		if m.Node != nil {
			m.ID = string(m.Node.ID)
		}
	case BufferedOpEdge:
		m.Edge = copyEdge(m.Edge)
		if m.Edge != nil {
			m.ID = string(m.Edge.ID)
		}
	}
	w.mu.Lock()
	w.readEpoch.Store((w.readEpoch.Load() + 2) | 1)
	if m.namesScope() {
		w.markReadScopeLocked(m.ID)
	}
	switch m.Kind {
	case BufferedOpNode:
		w.queue.ActiveLocked().addNode(m.Node)
	case BufferedOpEdge:
		w.queue.ActiveLocked().addEdge(m.Edge)
	case BufferedOpDelete:
		w.queue.ActiveLocked().addDelete(m.ID)
	}
	rotate := w.queue.AddOpsLocked(1)
	w.mu.Unlock()
	if rotate {
		w.queue.SignalRotation()
	}
	return nil
}

// AppendCommit appends one committed statement captured at transaction
// commit. It folds the statement's operations into the read overlay and
// counts every operation toward the size threshold. It returns the selected
// frame for the caller's existing claim publication policy.
func (w *WriteBehindBuffer) AppendCommit(c bufferedCommit) commitStates {
	w.mu.Lock()
	w.readEpoch.Store((w.readEpoch.Load() + 2) | 1)
	w.markCommitReadScopesLocked(c)
	// Select the acknowledged index frame before the buffer releases any
	// cascade images it doesn't need for physical materialization.
	accepted := context.Background()
	states, _ := newCommitStates(accepted, c.ops)
	w.queue.ActiveLocked().AddCommit(c)
	// Keep the pending-node index in step with the overlay once an
	// attached schema has asked for value indexing: buffered nodes answer
	// property-index seeks until their generation applies, and the schema's
	// committed index takes over from the replay's own maintenance.
	if len(w.trackedPairs) > 0 && w.pendingIndex == nil {
		// The index was released once empty (memory decay after a burst);
		// rebuild it from the tracked pairs before indexing this commit.
		w.pendingIndex = newPendingNodeIndex()
		for _, pair := range w.trackedPairs {
			w.pendingIndex.track(accepted, pair.label, pair.property, func(id NodeID) *Node {
				node, _ := w.nodeLocked(id)
				return node
			})
		}
	}
	if w.pendingIndex != nil {
		for _, op := range c.ops {
			switch op.Type {
			case OpCreateNode, OpUpdateNode:
				w.pendingIndex.replace(op.OldNode, op.Node)
			case OpDeleteNode:
				w.pendingIndex.remove(op.OldNode)
			}
		}
	}
	rotate := w.queue.AddOpsLocked(len(c.ops) + len(c.writes) + len(c.deletes))
	w.mu.Unlock()
	if rotate {
		w.queue.SignalRotation()
	}
	return states
}

func (w *WriteBehindBuffer) signal() { w.queue.SignalRotation() }

func (w *WriteBehindBuffer) signalDrain() { w.queue.SignalDrain() }

func (w *WriteBehindBuffer) drainOne(dispatch bool, until *CommitBuffer) {
	w.queue.DrainOne(dispatch, until)
}

func (w *WriteBehindBuffer) rotate(ctx context.Context, capture ...bool) ([]*CommitBuffer, error) {
	return w.queue.Rotate(ctx, len(capture) > 0 && capture[0])
}

// removeDrained drops the applied generation from the draining queue and
// retires its nodes from the pending-node index exactly once: the committed
// schema index covers them from the replay onward.
func (w *WriteBehindBuffer) removeDrained(buf *CommitBuffer) {
	w.mu.Lock()
	retired := w.queue.RetireFrontLocked(buf)
	if retired {
		w.retireReadScopesLocked(buf)
	}

	// The generation's writes are committed: the schema's committed index
	// now covers its nodes, so retire them from the pending index exactly
	// once. A later generation may already have replaced a node's entries;
	// the repair re-adds the newest still-pending version.
	if w.pendingIndex != nil && buf.retired.CompareAndSwap(false, true) {
		for _, c := range buf.commits {
			for _, op := range c.ops {
				switch op.Type {
				case OpCreateNode, OpUpdateNode:
					w.pendingIndex.remove(op.Node)
					if node, ok := w.nodeLocked(op.Node.ID); ok {
						w.pendingIndex.add(node)
					}
				case OpDeleteNode:
					w.pendingIndex.remove(op.OldNode)
					if node, ok := w.nodeLocked(op.NodeID); ok {
						w.pendingIndex.add(node)
					}
				}
			}
		}
	}
	// A burst fills the pending index with map buckets Go never shrinks;
	// drop it entirely once every generation has retired, so an idle
	// buffer returns its memory and the next lookup rebuilds it lazily.
	if w.pendingIndex != nil && w.pendingIndex.empty() {
		w.pendingIndex = nil
	}
	// Every retirement advances the epoch, also while the buffer holds others: a
	// transaction that began before it reads a store without this generation and has
	// to learn that it was replayed (replayedSinceBeginLocked).
	if empty := w.queue.ActiveOpsLocked() == 0 && len(w.queue.DrainingLocked()) == 0; empty || retired {
		epoch := (w.readEpoch.Load() + 2) | 1
		if empty {
			epoch &^= 1
		}
		w.readEpoch.Store(epoch)
	}
	w.mu.Unlock()
	if retired {
		buf.queueRetired.Store(true)
		if buf.beginPins.Load() == 0 {
			buf.releaseMemoryLeases()
		}
	}
}

// nodeLocked resolves the newest buffered version of id across the active
// and unapplied generations. Caller holds w.mu.
func (w *WriteBehindBuffer) nodeLocked(id NodeID) (*Node, bool) {
	state := w.entityStateLocked(bufferedNodeEntity, string(id))
	return state.node, state.found && !state.deleted
}

// pendingWriteSource: schemas attach the buffer so property-index (and
// ordered / not-null) lookups merge acknowledged-but-unflushed nodes exactly
// as the old AsyncEngine's pending writes did (#719). The Pokec batched
// load exposed the gap: MATCH (n:User {id: $x}) seeks the User(id) index
// while the user writes still sit in the buffer, matches nothing, and the
// CREATE silently produces no relationship.

// lockPendingWrites holds the pending nodes still until unlockPendingWrites,
// so a lookup combines the committed index with a stable buffer view.
func (w *WriteBehindBuffer) lockPendingWrites(ctx context.Context) (pendingWriteView, error) {
	if err := w.mu.RLockContext(ctx); err != nil {
		return pendingWriteView{}, err
	}
	// The lease is still owned by the returned source even when no mutation
	// can shadow a committed ID. Include raw order and draining generations:
	// a delete-only generation must never be mistaken for empty membership.
	if w.queue.ActiveOpsLocked() == 0 && len(w.queue.DrainingLocked()) == 0 && (w.queue.ActiveLocked() == nil || len(w.queue.ActiveLocked().order) == 0) {
		return pendingWriteView{}, nil
	}
	return pendingWriteView{index: w.pendingIndex, owner: w}, nil
}

// unlockPendingWrites releases the lock pendingWrites took.
func (w *WriteBehindBuffer) unlockPendingWrites() {
	w.mu.RUnlock()
}

// trackPendingValues indexes these (label, property) pairs of buffered
// nodes by value from now on, including the nodes already buffered.
func (w *WriteBehindBuffer) trackPendingValues(ctx context.Context, pairs []nodePropertyKey) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(pairs) == 0 {
		return nil
	}
	if err := w.mu.LockContext(ctx); err != nil {
		return err
	}
	defer w.mu.Unlock()
	missing := w.pendingIndex == nil
	for _, pair := range pairs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !slices.Contains(w.trackedPairs, pair) {
			missing = true
		}
	}
	if !missing {
		return nil
	}
	if len(pairs) == 1 && w.pendingIndex != nil {
		// track already builds and publishes a single pair atomically. There
		// must be no further fallible poll after that publication.
		pair := pairs[0]
		if err := w.pendingIndex.track(ctx, pair.label, pair.property, func(id NodeID) *Node {
			node, _ := w.nodeLocked(id)
			return node
		}); err != nil {
			return err
		}
		w.trackedPairs = append(w.trackedPairs, pair)
		return nil
	}
	// Keep the entire multi-pair publication private. track publishes each
	// completed pair into this candidate, never the live buffer on failure.
	candidate := newPendingNodeIndex()
	if w.pendingIndex == nil {
		nodes, _, err := w.allNodesOverlayLocked(ctx)
		if err != nil {
			return err
		}
		for _, node := range nodes {
			if err := ctx.Err(); err != nil {
				return err
			}
			candidate.add(node)
		}
	} else {
		candidate.byLabel = w.pendingIndex.byLabel // read-only under w.mu
		candidate.byValue = w.pendingIndex.byValue // track builds a replacement
		for pair, revision := range w.pendingIndex.pairRevision {
			candidate.pairRevision[pair] = revision
		}
		for label, properties := range w.pendingIndex.tracked {
			if err := ctx.Err(); err != nil {
				return err
			}
			candidate.tracked[label] = properties // track replaces the inner map
		}
		for pair, ids := range w.pendingIndex.byProperty {
			if err := ctx.Err(); err != nil {
				return err
			}
			candidate.byProperty[pair] = ids // track replaces each new population
		}
	}
	tracked := make([]nodePropertyKey, 0, len(w.trackedPairs)+len(pairs))
	for _, pair := range w.trackedPairs {
		if err := ctx.Err(); err != nil {
			return err
		}
		tracked = append(tracked, pair)
	}
	for _, pair := range pairs {
		if err := candidate.track(ctx, pair.label, pair.property, func(id NodeID) *Node {
			node, _ := w.nodeLocked(id)
			return node
		}); err != nil {
			return err
		}
		if !slices.Contains(tracked, pair) {
			tracked = append(tracked, pair)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w.pendingIndex, w.trackedPairs = candidate, tracked
	return nil
}

// KeyCandidates returns the newest buffered version of every unflushed node
// with label whose property has valueKey (an indexValueKey), looked up in the
// pending value index (the pair is tracked from its first use) instead of by
// copying every buffered node of the label: constraint validation calls it on
// every write of a bulk load.
func (w *WriteBehindBuffer) ensurePendingValueTracked(ctx context.Context, label, property string) error {
	pair := nodePropertyKey{label: label, property: property}
	if err := w.mu.RLockContext(ctx); err != nil {
		return err
	}
	tracked := slices.Contains(w.trackedPairs, pair)
	w.mu.RUnlock()
	if !tracked {
		return w.trackPendingValues(ctx, []nodePropertyKey{pair})
	}
	return ctx.Err()
}

func (w *WriteBehindBuffer) KeyCandidates(label, property string, valueKey interface{}) []*Node {
	// This exported context-free accessor owns its buffer maintenance lifetime.
	if err := w.ensurePendingValueTracked(context.Background(), label, property); err != nil {
		panic(err) // Background cannot cancel; do not silently lose candidates.
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	// A context-free buffer accessor: the copy runs on the buffer's own
	// lifetime, so it cannot be canceled (see bulkReadCancellation).
	nodes, _ := w.keyCandidatesLocked(context.Background(), label, property, valueKey)
	return nodes
}

func (w *WriteBehindBuffer) keyCandidatesLocked(ctx context.Context, label, property string, valueKey interface{}) ([]*Node, error) {
	if w == nil || w.pendingIndex == nil {
		return nil, nil // nothing unflushed (the index is released once empty)
	}
	ids := w.pendingIndex.byValue[pendingValueKey{label: label, property: property, value: valueKey}]
	var cancel bulkReadCancellation
	out := make([]*Node, 0, len(ids))
	for _, id := range ids {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		if node, ok := w.newestNodeLocked(id); ok {
			out = append(out, node)
		}
	}
	return out, nil
}

// newestNodeLocked is the newest buffered version of id across the unapplied
// generations, or false when the newest buffered write deleted it or none
// holds it. Caller holds w.mu.
func (w *WriteBehindBuffer) newestNodeLocked(id NodeID) (*Node, bool) {
	return w.nodeLocked(id)
}

// nodeSupersededLocked reports whether a committed index entry for id is
// stale: the buffer created, rewrote or deleted the node. The caller holds
// the pending-write lock (w.mu), so no locking here.
func (w *WriteBehindBuffer) nodeSupersededLocked(id NodeID) bool {
	return w.entityStateLocked(bufferedNodeEntity, string(id)).found
}

// Flush rotates the active generation and drains every generation
// synchronously, delivering their notifications. It retries failed applies
// and waits for a generation another drain is applying; if no generation
// makes progress for ~2s after an apply failed, it returns that error.
func (w *WriteBehindBuffer) Flush() error {
	return w.flush(true, false)
}

// flush is Flush. dispatch false leaves the notifications of the commits it
// replays to the caller; frontier true returns once the generations rotated
// before it started are retired, without chasing later ones: the write order
// (orderAfterBufferedCommits) holds the stripes of the caller's entities, so
// no commit of theirs enters a later generation.
func (w *WriteBehindBuffer) flush(dispatch, frontier bool) error {
	// flush owns no request context, so it states the detached completion
	// lifetime explicitly: the drain wait it starts cannot cancel.
	return w.flushContext(context.Background(), dispatch, frontier)
}

// flushContext drains the generations this caller observes under its
// completion lifetime. ctx is nonnil: a caller passes its own cancellable
// context, or the detached completion lifetime the owners without a request
// context select. A context whose Done is nil cannot cancel and waits for the
// generations alone, without a timer and without allocating per wait.
// A cancellable waiter never becomes the accepted replay owner.
func (w *WriteBehindBuffer) flushContext(ctx context.Context, dispatch, frontier bool) error {
	return w.queue.Flush(ctx, dispatch, frontier)
}

// LastErr returns the most recent apply error, if any.
func (w *WriteBehindBuffer) LastErr() error { return w.queue.LastErr() }

// Close stops and joins the worker. Callers must Flush first to drain.
func (w *WriteBehindBuffer) Close() { w.queue.Close() }

// GetNode resolves the latest buffered state for id across generations,
// newest first. Returns (value, found, deleted).
func (w *WriteBehindBuffer) GetNode(id NodeID) (*Node, bool, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	state := w.entityStateLocked(bufferedNodeEntity, string(id))
	return state.node, state.found, state.deleted
}

// GetEdge resolves the latest buffered state for id across generations,
// newest first. Returns (value, found, deleted).
func (w *WriteBehindBuffer) GetEdge(id EdgeID) (*Edge, bool, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	state := w.entityStateLocked(bufferedEdgeEntity, string(id))
	return state.edge, state.found, state.deleted
}

// LabelNodes returns buffered nodes carrying label, newest generation first,
// not yet applied. The caller merges these over committed rows.
func (w *WriteBehindBuffer) LabelNodes(label string) []*Node {
	nodes, _ := w.LabelOverlay(label)
	return nodes
}

// LabelOverlay returns the buffered state for label as (nodes, touched):
// nodes holds the newest buffered version of every ID the buffer wrote for
// the label (IDs the buffer deleted are excluded), newest generation first;
// touched holds every ID the buffer created, updated or deleted for the
// label. Callers merge over committed rows: drop committed rows whose ID is
// in touched and append the returned nodes. The returned node pointers are
// buffer-owned; callers must copy before handing them out.
func (w *WriteBehindBuffer) LabelOverlay(label string) ([]*Node, map[NodeID]bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	// A context-free buffer accessor: the copy runs on the buffer's own
	// lifetime, so it cannot be canceled (see bulkReadCancellation).
	nodes, touched, _ := w.labelOverlayLocked(context.Background(), label)
	return nodes, touched
}

// Keep closure-backed selection behind the nil check: captured result locals
// otherwise escape at function entry even when an empty overlay returns early.
func (w *WriteBehindBuffer) labelOverlayLocked(ctx context.Context, label string, prefixes ...string) ([]*Node, map[NodeID]bool, error) {
	if w == nil {
		return nil, nil, nil
	}
	return w.selectLabelOverlayLocked(ctx, label, prefixes...)
}

func (w *WriteBehindBuffer) selectLabelOverlayLocked(ctx context.Context, label string, prefixes ...string) ([]*Node, map[NodeID]bool, error) {
	touched := make(map[NodeID]bool)
	var out []*Node
	if err := w.visitEntityOverlayLocked(ctx, bufferedNodeEntity, func(buf *CommitBuffer, emit func(string) bool) {
		ids := buf.nodesByLabel[label]
		for i := len(ids) - 1; i >= 0; i-- {
			if !emit(string(ids[i])) {
				return
			}
		}
	}, func(id string, state bufferedEntityState) {
		touched[NodeID(id)] = true
		if !state.deleted && hasLabel(state.node.Labels, label) {
			out = append(out, state.node)
		}
	}, prefixes...); err != nil {
		return nil, nil, err
	}
	return out, touched, nil
}

// TypeOverlay is LabelOverlay for buffered edges of edgeType.
func (w *WriteBehindBuffer) TypeOverlay(edgeType string) ([]*Edge, map[EdgeID]bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	// A context-free buffer accessor: the copy runs on the buffer's own
	// lifetime, so it cannot be canceled (see bulkReadCancellation).
	edges, touched, _ := w.typeOverlayLocked(context.Background(), edgeType)
	return edges, touched
}

func (w *WriteBehindBuffer) typeOverlayLocked(ctx context.Context, edgeType string, prefixes ...string) ([]*Edge, map[EdgeID]bool, error) {
	if w == nil {
		return nil, nil, nil
	}
	touched := make(map[EdgeID]bool)
	var out []*Edge
	if err := w.visitEntityOverlayLocked(ctx, bufferedEdgeEntity, func(buf *CommitBuffer, emit func(string) bool) {
		ids := buf.edgesByType[edgeType]
		for i := len(ids) - 1; i >= 0; i-- {
			if !emit(string(ids[i])) {
				return
			}
		}
	}, func(id string, state bufferedEntityState) {
		touched[EdgeID(id)] = true
		if !state.deleted && state.edge.Type == edgeType {
			out = append(out, state.edge)
		}
	}, prefixes...); err != nil {
		return nil, nil, err
	}
	return out, touched, nil
}

// LookupNode resolves the newest buffered version of id, if the buffer has
// one. The returned pointer is buffer-owned; callers must copy it.
func (w *WriteBehindBuffer) LookupNode(id NodeID) (*Node, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.nodeLocked(id)
}

// NodeDeleted reports whether the buffer's newest state for id is a delete.
func (w *WriteBehindBuffer) NodeDeleted(id NodeID) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.entityStateLocked(bufferedNodeEntity, string(id)).deleted
}

// LookupEdge resolves the newest buffered version of id, if the buffer has
// one. The returned pointer is buffer-owned; callers must copy it.
func (w *WriteBehindBuffer) LookupEdge(id EdgeID) (*Edge, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	state := w.entityStateLocked(bufferedEdgeEntity, string(id))
	return state.edge, state.found && !state.deleted
}

// EdgeDeleted reports whether the buffer's newest state for id is a delete.
func (w *WriteBehindBuffer) EdgeDeleted(id EdgeID) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.entityStateLocked(bufferedEdgeEntity, string(id)).deleted
}

// AllNodesOverlay returns the buffered node state as (nodes, touched):
// nodes holds the newest buffered version of every node ID the buffer wrote
// (deleted IDs excluded), newest generation first; touched holds every node
// ID the buffer created, updated or deleted. Callers merge over committed
// rows: drop committed rows whose ID is in touched and append the returned
// nodes. The returned pointers are buffer-owned; callers must copy them.
func (w *WriteBehindBuffer) AllNodesOverlay() ([]*Node, map[NodeID]bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	// A context-free buffer accessor: the copy runs on the buffer's own
	// lifetime, so it cannot be canceled (see bulkReadCancellation).
	nodes, touched, _ := w.allNodesOverlayLocked(context.Background())
	return nodes, touched
}

func (w *WriteBehindBuffer) allNodesOverlayLocked(ctx context.Context, prefixes ...string) ([]*Node, map[NodeID]bool, error) {
	if w == nil {
		return nil, nil, nil
	}
	return w.selectAllNodesOverlayLocked(ctx, prefixes...)
}

func (w *WriteBehindBuffer) selectAllNodesOverlayLocked(ctx context.Context, prefixes ...string) ([]*Node, map[NodeID]bool, error) {
	touched := make(map[NodeID]bool)
	var out []*Node
	if err := w.visitEntityOverlayLocked(ctx, bufferedNodeEntity, func(buf *CommitBuffer, emit func(string) bool) {
		for id := range buf.nodes {
			if !emit(string(id)) {
				return
			}
		}
	}, func(id string, state bufferedEntityState) {
		touched[NodeID(id)] = true
		if !state.deleted {
			out = append(out, state.node)
		}
	}, prefixes...); err != nil {
		return nil, nil, err
	}
	return out, touched, nil
}

// AllEdgesOverlay is AllNodesOverlay for buffered edges.
func (w *WriteBehindBuffer) AllEdgesOverlay() ([]*Edge, map[EdgeID]bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	// A context-free buffer accessor: the copy runs on the buffer's own
	// lifetime, so it cannot be canceled (see bulkReadCancellation).
	edges, touched, _ := w.allEdgesOverlayLocked(context.Background())
	return edges, touched
}

func (w *WriteBehindBuffer) allEdgesOverlayLocked(ctx context.Context, prefixes ...string) ([]*Edge, map[EdgeID]bool, error) {
	if w == nil {
		return nil, nil, nil
	}
	return w.selectAllEdgesOverlayLocked(ctx, prefixes...)
}

func (w *WriteBehindBuffer) selectAllEdgesOverlayLocked(ctx context.Context, prefixes ...string) ([]*Edge, map[EdgeID]bool, error) {
	touched := make(map[EdgeID]bool)
	var out []*Edge
	if err := w.visitEntityOverlayLocked(ctx, bufferedEdgeEntity, func(buf *CommitBuffer, emit func(string) bool) {
		for id := range buf.edges {
			if !emit(string(id)) {
				return
			}
		}
	}, func(id string, state bufferedEntityState) {
		touched[EdgeID(id)] = true
		if !state.deleted {
			out = append(out, state.edge)
		}
	}, prefixes...); err != nil {
		return nil, nil, err
	}
	return out, touched, nil
}

// LabelCountDelta sums the derived label-count deltas of every buffered
// commit that has not been replayed yet, across all namespaces. The replay
// applies the same deltas to the persisted counters when it lands the
// generation, so reads see committed counts + this delta.
func (w *WriteBehindBuffer) LabelCountDelta(label string) int64 {
	// Author: storage-format-owners lane (Codex), 1 November 2026.
	total, _ := w.namedCountDelta(context.Background(), countDeltaKindLabel, "", label, false)
	return total
}

// LabelCountDeltaInNamespace is LabelCountDelta restricted to namespace.
func (w *WriteBehindBuffer) LabelCountDeltaInNamespace(namespace, label string) int64 {
	// Author: storage-format-owners lane (Codex), 1 November 2026.
	total, _ := w.namedCountDelta(context.Background(), countDeltaKindLabel, namespace, label, true)
	return total
}

// EdgeTypeCountDelta sums the derived edge-type count deltas of every
// buffered commit that has not been replayed yet, across all namespaces.
func (w *WriteBehindBuffer) EdgeTypeCountDelta(edgeType string) int64 {
	// Author: storage-format-owners lane (Codex), 1 November 2026.
	total, _ := w.namedCountDelta(context.Background(), countDeltaKindEdgeType, "", edgeType, false)
	return total
}

// EdgeTypeCountDeltaInNamespace is EdgeTypeCountDelta restricted to
// namespace.
func (w *WriteBehindBuffer) EdgeTypeCountDeltaInNamespace(namespace, edgeType string) int64 {
	// Author: storage-format-owners lane (Codex), 1 November 2026.
	total, _ := w.namedCountDelta(context.Background(), countDeltaKindEdgeType, namespace, edgeType, true)
	return total
}

// TypeEdges returns buffered edges of edgeType, newest generation first,
// not yet applied.
func (w *WriteBehindBuffer) TypeEdges(edgeType string) []*Edge {
	edges, _ := w.TypeOverlay(edgeType)
	return edges
}

// liveBuffers returns the active generation and every draining generation
// that has not been applied, newest first. The caller must hold w.mu.
func (w *WriteBehindBuffer) liveBuffers() []*CommitBuffer {
	buffers := make([]*CommitBuffer, 0, len(w.queue.DrainingLocked())+1)
	buffers = append(buffers, w.queue.ActiveLocked())
	for i := len(w.queue.DrainingLocked()) - 1; i >= 0; i-- {
		if !w.queue.DrainingLocked()[i].IsApplied() {
			buffers = append(buffers, w.queue.DrainingLocked()[i])
		}
	}
	return buffers
}

// NodeDeletedOverlay reports whether a buffered delete hides nodeID from
// committed reads (PR #1043 read-overlay parity).
func (w *WriteBehindBuffer) NodeDeletedOverlay(nodeID NodeID) bool {
	return w.NodeDeleted(nodeID)
}

// EdgeAdjacencyOverlay returns the buffered live edges adjacent to nodeID
// (outgoing or incoming) plus every buffered edge ID that committed adjacency
// scans must suppress, including live IDs shadowed by the buffer.
// nodeDeleted reports that a buffered delete
// hides the node itself, which hides all of its committed adjacency too.
// The returned edge pointers are buffer-owned; callers must copy them.
func (w *WriteBehindBuffer) EdgeAdjacencyOverlay(nodeID NodeID, outgoing bool) (live []*Edge, suppressed map[EdgeID]struct{}, nodeDeleted bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	// A context-free buffer accessor: the copy runs on the buffer's own
	// lifetime, so it cannot be canceled (see bulkReadCancellation).
	live, suppressed, nodeDeleted, _ = w.edgeAdjacencyOverlayLocked(context.Background(), nodeID, outgoing)
	return live, suppressed, nodeDeleted
}

func (w *WriteBehindBuffer) edgeAdjacencyOverlayLocked(ctx context.Context, nodeID NodeID, outgoing bool) (live []*Edge, suppressed map[EdgeID]struct{}, nodeDeleted bool, err error) {
	if w == nil {
		return nil, nil, false, nil
	}
	return w.selectEdgeAdjacencyOverlayLocked(ctx, nodeID, outgoing)
}

func (w *WriteBehindBuffer) selectEdgeAdjacencyOverlayLocked(ctx context.Context, nodeID NodeID, outgoing bool) (live []*Edge, suppressed map[EdgeID]struct{}, nodeDeleted bool, err error) {
	nodeDeleted = w.entityStateLocked(bufferedNodeEntity, string(nodeID)).deleted
	suppressed = make(map[EdgeID]struct{})
	if err := w.visitEntityOverlayLocked(ctx, bufferedEdgeEntity, func(buf *CommitBuffer, emit func(string) bool) {
		for _, id := range buf.adjacencyIDs(nodeID, outgoing) {
			if !emit(string(id)) {
				return
			}
		}
	}, func(id string, state bufferedEntityState) {
		// Both replacements and tombstones shadow the committed identity.
		suppressed[EdgeID(id)] = struct{}{}
		if state.deleted || nodeDeleted {
			return
		}
		edge := state.edge
		if (outgoing && edge.StartNode == nodeID) || (!outgoing && edge.EndNode == nodeID) {
			live = append(live, edge)
		}
	}); err != nil {
		return nil, nil, false, err
	}
	return live, suppressed, nodeDeleted, nil
}

// EdgesBetweenOverlay returns the buffered live edges from source to target
// and the deleted-edge set committed between-index results must suppress.
// sourceDeleted / targetDeleted report buffered deletes of the endpoints,
// which hide all committed between results for them.
func (w *WriteBehindBuffer) EdgesBetweenOverlay(source, target NodeID) (live []*Edge, suppressed map[EdgeID]struct{}, sourceDeleted, targetDeleted bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	// A context-free buffer accessor: the copy runs on the buffer's own
	// lifetime, so it cannot be canceled (see bulkReadCancellation).
	live, suppressed, sourceDeleted, targetDeleted, _ = w.edgesBetweenOverlayLocked(context.Background(), source, target)
	return live, suppressed, sourceDeleted, targetDeleted
}

func (w *WriteBehindBuffer) edgesBetweenOverlayLocked(ctx context.Context, source, target NodeID) (live []*Edge, suppressed map[EdgeID]struct{}, sourceDeleted, targetDeleted bool, err error) {
	live, suppressed, _, err = w.edgeAdjacencyOverlayLocked(ctx, source, true)
	if err != nil {
		return nil, nil, false, false, err
	}
	var cancel bulkReadCancellation
	filtered := live[:0]
	for _, e := range live {
		if err := cancel.check(ctx); err != nil {
			return nil, nil, false, false, err
		}
		if e.EndNode == target {
			filtered = append(filtered, e)
		}
	}
	sourceDeleted = w.entityStateLocked(bufferedNodeEntity, string(source)).deleted
	targetDeleted = w.entityStateLocked(bufferedNodeEntity, string(target)).deleted
	return filtered, suppressed, sourceDeleted, targetDeleted, nil
}

// EdgeCountDelta is the buffered total edge-count delta: creates minus
// deletes across every generation that has not been replayed yet.
func (w *WriteBehindBuffer) EdgeCountDelta() int64 {
	delta, _ := w.totalCountDeltaForPrefix(context.Background(), "", true)
	return delta
}

// EdgeCountDeltaForPrefix is the buffered total edge-count delta restricted to
// edges whose ID starts with prefix: live buffered edge IDs minus buffered
// deleted edge IDs. prefix may be empty for the whole graph.
func (w *WriteBehindBuffer) EdgeCountDeltaForPrefix(prefix string) int64 {
	delta, _ := w.totalCountDeltaForPrefix(context.Background(), prefix, true)
	return delta
}

// NodeCountDeltaForPrefix is the buffered total node-count delta restricted to
// nodes whose ID starts with prefix: live buffered node IDs minus buffered
// deleted node IDs. prefix may be empty for the whole graph.
func (w *WriteBehindBuffer) NodeCountDeltaForPrefix(prefix string) int64 {
	delta, _ := w.totalCountDeltaForPrefix(context.Background(), prefix, false)
	return delta
}

// PendingOps reports how many mutations are buffered but not yet applied.
func (w *WriteBehindBuffer) PendingOps() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	total := w.queue.ActiveOpsLocked()
	for _, buf := range w.queue.DrainingLocked() {
		if !buf.IsApplied() {
			total += len(buf.Mutations())
		}
	}
	return total
}

// TargetSize returns the current generation rotation threshold.
func (w *WriteBehindBuffer) TargetSize() int { return w.queue.TargetSize() }

// DrainOpsPerSecond returns the measured drain throughput.
func (w *WriteBehindBuffer) DrainOpsPerSecond() float64 { return w.queue.DrainOpsPerSecond() }

// CurrentInterval returns the current generation rotation delay.
func (w *WriteBehindBuffer) CurrentInterval() time.Duration { return w.queue.CurrentInterval() }

// SetWarn installs the sizing-mismatch reporter.
func (w *WriteBehindBuffer) SetWarn(warn func(string)) { w.queue.SetWarn(warn) }

// setDispatch installs the engine callback before the empty buffer is published.
// Timer drains may already run, so both installation and reads use mu.
func (w *WriteBehindBuffer) setDispatch(dispatch func()) {
	w.mu.Lock()
	w.dispatch = dispatch
	w.mu.Unlock()
}
