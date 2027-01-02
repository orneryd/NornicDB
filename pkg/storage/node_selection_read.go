package storage

import (
	"cmp"
	"context"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/internal/idorder"
)

// NodeSelection names the nodes one read asks for and how much of each the
// caller uses.
type NodeSelection struct {
	// IDs are the nodes to read. An ID named twice is answered for each of its
	// positions.
	IDs []NodeID
	// Presence asks only whether each node exists and is visible. The visitor
	// then receives no node, and no node body is read unless a visibility
	// policy has to see it.
	Presence bool
	// Properties are the properties each node carries. A nil slice asks for
	// every property, an empty one for none; identity, labels and timestamps
	// are always there. Presence leaves it unused.
	Properties []string
	// EstimatedPopulation is the expected scope of a read split into selections.
	// It only guides cache admission. A zero estimate uses the selection's size.
	EstimatedPopulation int
	// ValuesOnly says that the visitor uses no more of a node than its ID and the
	// named Properties. Its labels and timestamps can then be left out.
	ValuesOnly bool
	// Seen remembers, for reads of Presence, the nodes found under Numbers, one
	// number for each of IDs. Storage is asked only about the nodes it does not
	// know, or that were written since they were seen or since the read's view.
	// Recheck then gets the positions Seen answered and clears each whose node no
	// longer has its number: a change to such a node could not be taken in. All
	// three are left out together.
	Seen    *NodePresence
	Numbers []uint32
	Recheck func(known []bool)
}

// NodeSelectionReader is an optional extension interface for reading many
// known nodes at once. One view answers the whole selection under the same
// visibility as BatchNodeWithoutEmbeddingsReader, and never returns a stored
// embedding vector.
//
// visit receives the position in selection.IDs of each node that exists and is
// visible, in no promised order; a missing or hidden node is not visited. It
// runs inside the read and must not write to the store. The node belongs to
// the caller. An engine that wraps one without this capability returns
// ErrNotImplemented before the first visit.
//
// For example, to read one short property beside a large text:
//
//	err := reader.ReadNodeSelection(ctx, storage.NodeSelection{IDs: ids, Properties: []string{"title"}},
//		func(position int, node *storage.Node) error { titles[position] = node.Properties["title"]; return nil })
type NodeSelectionReader interface {
	ReadNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) error
}

var (
	_ NodeSelectionReader = (*BadgerEngine)(nil)
	_ NodeSelectionReader = (*MemoryEngine)(nil)
	_ NodeSelectionReader = (*WALEngine)(nil)
	_ NodeSelectionReader = (*NamespacedEngine)(nil)
	_ NodeSelectionReader = (*badgerReadSnapshot)(nil)
	_ NodeSelectionReader = (*namespacedEntityReadSnapshot)(nil)
)

// SupportsQueryNodeSelection reports whether a native selection preserves
// this engine's query visibility. Transparent wrappers opt in by returning
// themselves from QueryNodeSelectionOwner when they forward selections
// without introducing another visibility decision.
func SupportsQueryNodeSelection(engine Engine) bool {
	return supportsNodeSelection(engine, false)
}

// SupportsFilteredSelection reports whether StreamNodesWithOptions honors
// ordered candidate IDs through the complete native wrapper chain.
func SupportsFilteredSelection(engine Engine) bool {
	return supportsNodeSelection(engine, true)
}

func supportsNodeSelection(engine Engine, filtered bool) bool {
	for {
		switch e := engine.(type) {
		case *BadgerEngine:
			return true
		case *MemoryEngine:
			return filtered
		case *NamespacedEngine:
			engine = e.GetInnerEngine()
		case *WALEngine:
			engine = e.GetInnerEngine()
		default:
			owner, ok := engine.(interface{ QueryNodeSelectionOwner() Engine })
			next, unwraps := engine.(EngineUnwrapper)
			// A wrapper that simply embeds a native owner does not gain
			// its permission to choose a different read method.
			if !ok || !unwraps || reflect.ValueOf(engine).Kind() != reflect.Pointer || owner.QueryNodeSelectionOwner() != engine {
				return false
			}
			inner := next.GetInnerEngine()
			if inner == engine {
				return false
			}
			engine = inner
		}
	}
}

// ReadNodeSelectionThrough reads selection through engine, or returns
// ErrNotImplemented when it has no NodeSelectionReader. Wrapping engines share
// it to forward the read.
func ReadNodeSelectionThrough(ctx context.Context, engine Engine, selection NodeSelection, visit func(position int, node *Node) error) error {
	reader, ok := engine.(NodeSelectionReader)
	if !ok {
		return ErrNotImplemented
	}
	return reader.ReadNodeSelection(ctx, selection, visit)
}

// ReadNodeSelection forwards the read: WAL writes are never reflected in reads.
func (w *WALEngine) ReadNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) error {
	return ReadNodeSelectionThrough(ctx, w.engine, selection, visit)
}

// ReadNodeSelection reads this database's nodes and returns them under the IDs
// the caller named.
func (n *NamespacedEngine) ReadNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) error {
	if visit == nil {
		return ErrInvalidData
	}
	ids := selection.IDs
	selection.IDs = qualifiedNodeIDs(n.scope, ids)
	return ReadNodeSelectionThrough(ctx, n.inner, selection, func(position int, node *Node) error {
		return visit(position, n.toUserNode(node, nodeUserView{owned: true, keyed: true, id: ids[position]}))
	})
}

// qualifiedNodeIDs is PrefixNodeID for each of ids. The qualified IDs share one
// buffer, so a large selection costs no allocation per node.
func qualifiedNodeIDs(scope string, ids []NodeID) []NodeID {
	size := 0
	for _, id := range ids {
		size += len(scope) + len(id)
	}
	var buffer strings.Builder
	buffer.Grow(size)
	ends := make([]int, len(ids))
	for index, id := range ids {
		if !strings.HasPrefix(string(id), scope) {
			buffer.WriteString(scope)
		}
		buffer.WriteString(string(id))
		ends[index] = buffer.Len()
	}
	all, start := buffer.String(), 0
	qualified := make([]NodeID, len(ids))
	for index, end := range ends {
		qualified[index] = NodeID(all[start:end])
		start = end
	}
	return qualified
}

// ReadNodeSelection reads this database's nodes at the snapshot.
func (s *namespacedEntityReadSnapshot) ReadNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) error {
	if visit == nil {
		return ErrInvalidData
	}
	reader, ok := s.reader.(NodeSelectionReader)
	if !ok {
		return ErrNotImplemented
	}
	ids := selection.IDs
	selection.IDs = qualifiedNodeIDs(s.n.scope, ids)
	return reader.ReadNodeSelection(ctx, selection, func(position int, node *Node) error {
		return visit(position, s.n.toUserNode(node, nodeUserView{owned: true, keyed: true, id: ids[position]}))
	})
}

// ReadNodeSelection reads the nodes as the snapshot holds them, its captured
// write-behind overlay included.
func (s *badgerReadSnapshot) ReadNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) error {
	if visit == nil {
		return ErrInvalidData
	}
	if len(selection.IDs) == 0 {
		return ctx.Err()
	}
	read, err := s.selectionRead(ctx, selection, visit)
	if err != nil {
		return err
	}
	read.db = s.view.db
	return s.view.withView(ctx, func(txn *badger.Txn) error { return read.run(ctx, txn) })
}

// selectionRead is a selection read with the snapshot's overlay.
func (s *badgerReadSnapshot) selectionRead(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) (*nodeSelectionRead, error) {
	read := newNodeSelectionRead(s.b, selection, visit)
	if len(s.nodesTouched) > 0 {
		overlay := make(map[NodeID]*Node, len(s.overlayNodes))
		for _, node := range s.overlayNodes {
			overlay[node.ID] = node
		}
		read.buffered = make(map[int]bufferedEntityState)
		for position, id := range selection.IDs {
			if err := read.cancel.check(ctx); err != nil {
				return nil, err
			}
			if s.nodesTouched[id] {
				node := overlay[id]
				hidden := node == nil || s.b.filterEntityByDecay(visibleRead, node, read.now)
				read.buffered[position] = bufferedEntityState{node: node, found: true, deleted: hidden}
			}
		}
	}
	return read, nil
}

const (
	// nodeSelectionPassShare: a selection of at least one in this many of the
	// scope's nodes is read in one pass over the node records, a smaller one
	// with one lookup per node. A lookup costs as much as this many steps of the
	// pass over short records.
	nodeSelectionPassShare = 8
	// nodeSelectionStepBytes: stepping over a record costs one more step for
	// each of these bytes, because its block is read and decompressed.
	nodeSelectionStepBytes = 1 << 10
	// nodeSelectionSeekAfter is how many unselected records the pass steps over
	// before it seeks the next selected one.
	nodeSelectionSeekAfter = 64
)

// ReadNodeSelection implements NodeSelectionReader. Acknowledged writes that
// are still buffered answer for their nodes before the stored records do.
func (b *BadgerEngine) ReadNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) error {
	return b.readNodeSelection(ctx, selection, visit, visibleRead)
}

func (b *BadgerEngine) readNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error, visibility readVisibility) error {
	if visit == nil {
		return ErrInvalidData
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(selection.IDs) == 0 {
		return nil
	}
	if err := b.ensureOpen(false); err != nil {
		return err
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurScan)
	read := newNodeSelectionRead(b, selection, visit)
	read.visibility = visibility
	if visibility == visibleRead {
		read.keepBodies()
	}
	return b.readNodeSelectionView(ctx, read)
}

func (b *BadgerEngine) readNodeSelectionView(ctx context.Context, read *nodeSelectionRead) error {
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) { read.capture(ctx, w) }, readViewOptions{scopeKind: readNodeIDsScope, nodeIDs: read.ids})
	if err != nil {
		return err
	}
	read.db = view.db
	return view.readAndClose(ctx, func(txn *badger.Txn) error {
		if read.captureErr != nil {
			return read.captureErr
		}
		return read.run(ctx, txn)
	})
}

// NodeProjectionBatchSize bounds the number of independently matched
// endpoints that can share one buffered read.
const NodeProjectionBatchSize = 64

// ReadBufferedNodeProjection answers a small projection from one acknowledged
// write-behind view. An empty selection checks whether the transaction can
// use this route. An unanswered selection keeps the ordinary point reader.
func (tx *BadgerTransaction) ReadBufferedNodeProjection(ctx context.Context, ids []NodeID, properties []string, nodes []*Node) (bool, error) {
	if err := tx.mu.LockContext(ctx); err != nil {
		return false, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return false, err
	}
	if len(ids) > NodeProjectionBatchSize || len(nodes) != len(ids) || len(properties) != 1 ||
		!tx.readsLiveWriteBehindLocked() || tx.commitMode != CommitModeImplicit ||
		tx.engine.projected || tx.engine.visibilityFiltered() ||
		len(tx.pendingNodes) != 0 || len(tx.deletedNodes) != 0 || len(tx.connectedDeletes) != 0 ||
		tx.entityLocks.latest != 0 || len(tx.entityLocks.endpoints) != 0 {
		return false, nil
	}
	if len(ids) == 0 {
		return true, ctx.Err()
	}
	for _, id := range ids {
		if namespaceForNodeID(id) != tx.namespace || tx.readsNodeLastCommittedLocked(id) {
			return false, nil
		}
	}
	clear(nodes)
	read := newNodeSelectionRead(tx.engine, NodeSelection{IDs: ids, Properties: properties}, func(position int, node *Node) error {
		nodes[position] = node
		return nil
	})
	read.admit = false
	read.bindProjectionSource = true
	if err := tx.engine.readNodeSelectionView(ctx, read); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		clear(nodes)
		// Invoke the ordinary endpoint owner for the same secondary scan
		// and diagnostics it would select after a failed point read.
		return false, nil
	}
	for _, node := range nodes {
		if node != nil {
			tx.markWriteOwnedReadOriginLocked(node)
			if err := tx.noteDeliveredLocked(ctx, node, properties, false); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

// nodeSelectionRead is one ReadNodeSelection call.
type nodeSelectionRead struct {
	filtered   func(*badger.Txn) error
	engine     *BadgerEngine
	selection  NodeSelection
	visibility readVisibility
	ids        []NodeID
	presence   bool
	properties []string
	include    map[string]struct{}
	visit      func(position int, node *Node) error
	now        int64
	cancel     bulkReadCancellation

	// buffered holds the write-behind state of the selected nodes that have
	// one, by position.
	buffered   map[int]bufferedEntityState
	captureErr error
	// db is the handle the read's view was opened on: helpers read at the same
	// timestamp through transactions of their own.
	db *managedBadgerDB
	// lookups is whether the records left are read with one lookup each.
	lookups atomic.Bool

	// keep is whether what is read of a node's body stays in the body cache for
	// the next read, and generation the node cache's before the view was opened
	// (markNodeBodyCurrent).
	keep       bool
	generation uint64
	// admit is whether a whole body that is read may enter the body cache.
	admit bool

	// Mutation candidates preserve the native point reader's body source and
	// decode metadata, including inline vectors, through their ordinary owner.
	bindProjectionSource bool

	// seen is whether this read uses selection.Seen: known marks the positions
	// it answers, found lists those storage answered for.
	seen  bool
	known []bool
	found []int
}

func newNodeSelectionRead(b *BadgerEngine, selection NodeSelection, visit func(position int, node *Node) error) *nodeSelectionRead {
	seen := selection.Presence && selection.Seen != nil && selection.Seen.engine == b && selection.Recheck != nil && len(selection.Numbers) == len(selection.IDs)
	return &nodeSelectionRead{
		engine: b, selection: selection, visibility: visibleRead, ids: selection.IDs, presence: selection.Presence, seen: seen,
		properties: selection.Properties, include: propertyProjectionSet(selection.Properties),
		visit: visit, now: DecayScoringTime(), admit: b.projectedLabelBodyAdmission(int64(max(len(selection.IDs), selection.EstimatedPopulation))),
	}
}

// keepBodies lets a read of node bodies keep what it reads of them in the body
// cache, and take it from there: a search that asks for the same few values of
// its hits again reads no record. That is only the selected properties, or the
// whole body when a visibility policy has to see it. A selection the cache cannot
// hold would only evict itself (projectedLabelBodyAdmission), and has_embedding
// is no part of a body.
func (r *nodeSelectionRead) keepBodies() {
	reads := r.properties != nil
	if r.presence {
		reads = r.engine.visibilityFiltered()
	}
	r.keep = reads && r.engine.projectedLabelBodyAdmission(int64(len(r.ids))) &&
		!slices.Contains(r.properties, hasEmbeddingProperty)
	r.generation = r.engine.nodeCacheGen.current()
}

// visitKept answers the records whose bodies the cache holds for the view of
// txn, and returns the others in their order. An entry marked current is the
// node's last committed body, and every commit removes the entries it replaces
// before a view can see it. So one that is no newer than the view is the body the
// view sees.
func (r *nodeSelectionRead) visitKept(ctx context.Context, txn *badger.Txn, records []selectedNodeRecord) ([]selectedNodeRecord, error) {
	if !r.keep {
		return records, nil
	}
	filtered := r.visibility == visibleRead && r.engine.visibilityFiltered()
	properties, access := r.properties, nodeBodyDetached
	if filtered {
		properties, access = nil, nodeBodyBorrowed
	}
	others := records[:0]
	for _, record := range records {
		if err := r.cancel.check(ctx); err != nil {
			return nil, err
		}
		read := r.engine.readNodeBodyCache(r.ids[record.position], 0, properties, access, false, true)
		if !read.complete || read.version > txn.ReadTs() {
			others = append(others, record)
			continue
		}
		node := read.node
		if filtered {
			if r.engine.filterEntityByDecay(r.visibility, node, r.now) {
				continue
			}
			node = r.selected(node)
		}
		if err := r.visit(record.position, node); err != nil {
			return nil, err
		}
	}
	return others, nil
}

// selected is what the visitor gets of a whole body.
func (r *nodeSelectionRead) selected(node *Node) *Node {
	if r.presence {
		return nil
	}
	return projectCachedNodeForRead(node, r.properties, true)
}

func (r *nodeSelectionRead) capture(ctx context.Context, w *WriteBehindBuffer) {
	if w == nil {
		return
	}
	for position, id := range r.ids {
		if r.captureErr = r.cancel.check(ctx); r.captureErr != nil {
			return
		}
		if state := w.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: r.engine, visibility: r.visibility}); state.found {
			if r.buffered == nil {
				r.buffered = make(map[int]bufferedEntityState)
			}
			r.buffered[position] = state
		}
	}
}

func (r *nodeSelectionRead) run(ctx context.Context, txn *badger.Txn) error {
	if r.filtered != nil {
		return r.filtered(txn)
	}
	for position, state := range r.buffered {
		if err := r.cancel.check(ctx); err != nil {
			return err
		}
		if state.deleted || state.node == nil {
			continue
		}
		node := r.selected(state.node)
		if r.bindProjectionSource {
			r.engine.bindNodeReadOwner(node, r.ids[position])
		}
		if err := r.visit(position, node); err != nil {
			return err
		}
	}
	// What a visibility policy hides changes without a commit.
	r.seen = r.seen && !r.engine.visibilityFiltered()
	if r.seen {
		r.known = r.selection.Seen.known(txn.ReadTs(), r.ids, r.selection.Numbers)
		r.selection.Recheck(r.known)
		for position, known := range r.known {
			if err := r.cancel.check(ctx); err != nil {
				return err
			}
			if !known {
				continue
			}
			if _, buffered := r.buffered[position]; buffered {
				continue // already answered
			}
			if err := r.visit(position, nil); err != nil {
				return err
			}
		}
	}
	records, scope := r.recordOrder()
	records, err := r.visitKept(ctx, txn, records)
	if err != nil {
		return err
	}
	if records, err = r.valuesFromIndex(ctx, txn, records); err != nil {
		return err
	}
	if err := r.readStored(ctx, txn, records, scope); err != nil {
		return err
	}
	if r.seen {
		r.selection.Seen.remember(txn.ReadTs(), r.found, r.ids, r.selection.Numbers)
	}
	// A read cancelled between two checks did not answer its caller either.
	return ctx.Err()
}

// readStored reads the ordered records, alone or with helpers
// (node_selection_workers.go).
func (r *nodeSelectionRead) readStored(ctx context.Context, txn *badger.Txn, records []selectedNodeRecord, scope string) error {
	onePass, err := r.readsInOnePass(ctx, len(records), scope)
	if err != nil {
		return err
	}
	r.lookups.Store(!onePass)
	if len(records) > nodeSelectionAlone {
		return r.readShared(ctx, txn, records, scope)
	}
	_, err = r.worker(txn, scope, r.answer).read(ctx, records)
	return err
}

// answer hands the visitor one stored node, nil when only its presence is asked.
func (r *nodeSelectionRead) answer(position int, node *Node) error {
	if r.seen && r.selection.Numbers[position] != NodeWithoutNumber {
		r.found = append(r.found, position)
	}
	return r.visit(position, node)
}

// markKept lets later reads take the body the cache now holds of a stored record
// without reading that record.
func (r *nodeSelectionRead) markKept(txn *badger.Txn, item *badger.Item, id NodeID) {
	if r.keep && item.ExpiresAt() == 0 {
		r.engine.markNodeBodyCurrent(id, item.Version(), txn.ReadTs(), r.generation)
	}
}

// selectedNodeRecord is one selected node in record order. key orders it among
// the others as its ID does (idorder.Prefixes).
type selectedNodeRecord struct {
	key      uint64
	position int
}

// recordOrder lists the positions the stored records answer in the order of
// their keys, and the database prefix all their IDs share ("" when there is
// none).
func (r *nodeSelectionRead) recordOrder() ([]selectedNodeRecord, string) {
	records := make([]selectedNodeRecord, 0, len(r.ids)-len(r.buffered))
	for position, id := range r.ids {
		if id == "" || (r.seen && r.known[position]) {
			continue
		}
		if len(r.buffered) > 0 {
			if _, found := r.buffered[position]; found {
				continue
			}
		}
		records = append(records, selectedNodeRecord{position: position})
	}
	shared, keys := idorder.Prefixes(len(records), func(index int) string { return string(r.ids[records[index].position]) })
	for index := range records {
		records[index].key = keys[index]
	}
	slices.SortFunc(records, func(left, right selectedNodeRecord) int {
		if order := cmp.Compare(left.key, right.key); order != 0 {
			return order
		}
		return cmp.Compare(r.ids[left.position], r.ids[right.position])
	})
	database := strings.IndexByte(shared, ':')
	return records, shared[:database+1]
}

// readsInOnePass chooses only how the records are read. A count that cannot be
// read leaves the lookups.
func (r *nodeSelectionRead) readsInOnePass(ctx context.Context, selected int, scope string) (bool, error) {
	if selected <= labelScanPointLookups {
		return false, nil
	}
	total, err := r.engine.entityCountByPrefix(ctx, scope, prefixNode)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	return err == nil && int64(selected) >= total/nodeSelectionPassShare, nil
}
