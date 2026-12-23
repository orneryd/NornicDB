package storage

import (
	"context"
	"strings"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// labelScanPointLookups is how many of a label's nodes a scan reads with one
// record lookup each before it may switch to a single pass over the node
// records. A scan stopped within this prefix (LIMIT) stays on point lookups.
const labelScanPointLookups = 1024

// Keep the old small-tail cutoff. A scan of a larger label also streams
// this many rows after the point prefix before starting a dense read.
const labelScanMaxBuffered = 1024

// A dense scan must not turn into an unbounded sort of hydrated records.
// The count is a hint only. Both the label keys and the accumulated images
// have independent limits, even if the count belongs to a newer snapshot.
const (
	labelScanMaxIDs     = 512 << 10
	labelScanIDBytes    = 32 << 20
	labelScanImageBytes = 128 << 20
)

// labelScanTail owns the point prefix and the ordered record pass for
// materialized, live and snapshot label reads. Its callbacks keep each
// caller's existing cache, projection, visibility and hydration contracts.
type labelScanTail struct {
	txn    *badger.Txn
	cached func(NodeID) (node *Node, hit, kept bool)
	decode func(NodeID, *badger.Item, bool) (*Node, error)

	ids       []NodeID
	order     []int32
	bytes     int
	seen      int
	labelled  int
	admission nodeBodyCacheAdmission
}

func (tail *labelScanTail) point(id NodeID, emit func(*Node) error) error {
	var kept bool
	if tail.cached != nil {
		var hit bool
		var node *Node
		node, hit, kept = tail.cached(id)
		if hit {
			return emit(node)
		}
	}
	item, err := tail.txn.Get(nodeKey(id))
	if err == badger.ErrKeyNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	node, err := tail.decode(id, item, kept)
	if err != nil {
		return err
	}
	return emit(node)
}

// visit delays the density lookup until the caller has consumed the point
// prefix. Count hints only select the strategy. The caller's index cursor
// and record transaction remain the owners of membership and visibility.
func (tail *labelScanTail) visit(ctx context.Context, b *BadgerEngine, scope, label string, id NodeID, emit func(*Node) error) error {
	tail.seen++
	if tail.seen == labelScanPointLookups+1 {
		covers, labelled, err := b.labelCoversScope(ctx, scope, label)
		if err != nil {
			return err
		}
		// Reading a label larger than the cache would continually evict
		// entries before the next scan can use them. Keep cache hits, but
		// skip filling new images once this read knows it cannot fit.
		if !b.projectedLabelBodyAdmission(labelled) {
			tail.admission = nodeBodyCacheNoAdmit
		}
		if covers && labelled > 0 && labelled <= labelScanMaxIDs {
			tail.labelled = int(labelled)
		}
	}
	const prefix = labelScanPointLookups + labelScanMaxBuffered
	if tail.labelled == 0 || (tail.labelled > prefix && tail.seen <= prefix) {
		return tail.point(id, emit)
	}
	if len(tail.ids) == labelScanMaxIDs || len(id) > labelScanIDBytes-tail.bytes {
		var cancel bulkReadCancellation
		for _, pending := range tail.ids {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			if err := tail.point(pending, emit); err != nil {
				return err
			}
		}
		tail.ids = nil
		tail.labelled = 0
		return tail.point(id, emit)
	}
	if tail.ids == nil {
		tail.ids = make([]NodeID, 0, max(0, tail.labelled-tail.seen+1))
	}
	tail.bytes += len(id)
	tail.ids = append(tail.ids, id)
	return nil
}

// walk shares only the ordered IDs after the point prefix, and only for
// a complete, ready label index unchanged at the caller's snapshot.
// Bodies, projections and visibility checks still use each caller's view.
func (tail *labelScanTail) walk(ctx context.Context, b *BadgerEngine, it labelIndexReader, scope, label string, after NodeID, tombstones bool, touched map[NodeID]bool, emit func(*Node) error) error {
	_, ready := it.(*nodeIndexReader)
	reuse := ready && after == "" && !tombstones && len(touched) == 0
	recent := &b.filteredLabelScans
	var cancel bulkReadCancellation
	const prefix = labelScanPointLookups + labelScanMaxBuffered
	for it.Next() {
		if err := cancel.check(ctx); err != nil {
			return err
		}
		id := it.NodeID()
		if (tombstones && hasIndexTombstone(tail.txn, it.IndexKey())) || touched[id] {
			continue
		}
		if err := tail.visit(ctx, b, scope, label, id, emit); err != nil {
			return err
		}
		if reuse && tail.seen == prefix && tail.labelled > prefix {
			recent.mu.Lock()
			prev := recent.dense
			recent.mu.Unlock()
			if prev.scope == scope && prev.label == label && prev.ids != nil && b.labelWalkValid(label, prev.source, tail.txn.ReadTs()) {
				tail.ids, tail.order = prev.ids, prev.order
				if tail.cached != nil || tail.order != nil {
					return tail.read(ctx, scope, emit)
				}
				tail.bytes = prev.idBytes
				break
			}
		}
	}
	if err := it.Err(); err != nil {
		return err
	}
	// Keep one bounded index order, including up to four bytes per
	// candidate for the corresponding physical walk. Retain no row data.
	remember := reuse && tail.labelled > prefix && len(tail.ids) > 0 && int64(tail.bytes+16*cap(tail.ids)+4*len(tail.ids)) <= min(24<<20, b.nodeReadCacheLimit()/8)
	if remember && tail.cached == nil {
		tail.order = make([]int32, 0, len(tail.ids))
	}
	if err := tail.read(ctx, scope, emit); err != nil {
		return err
	}
	if remember {
		if len(tail.order) != len(tail.ids) {
			tail.order = nil
		}
		recent.mu.Lock()
		if tail.txn.ReadTs() >= recent.dense.source {
			recent.dense = recentLabelScan{scope: scope, label: label, source: tail.txn.ReadTs(), ids: tail.ids, idBytes: tail.bytes, order: tail.order}
		}
		recent.mu.Unlock()
	}
	return nil
}

// read resolves dense candidates in record order but delivers them in index
// order. Stop the record walk on the first decode error or when the estimated
// image budget fills. Read outstanding IDs on demand, so an earlier visitor
// stop or failure takes precedence over a later corrupt record.
func (tail *labelScanTail) read(ctx context.Context, scope string, emit func(*Node) error) error {
	if len(tail.ids) == 0 {
		return nil
	}
	var cancel bulkReadCancellation
	// Deliver a resident prefix immediately. A full hit needs neither a
	// position table nor a second set of references to every cached row.
	start := 0
	if tail.cached != nil {
		for i, id := range tail.ids {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			node, hit, _ := tail.cached(id)
			if !hit {
				break
			}
			if err := emit(node); err != nil {
				return err
			}
			start = i + 1
		}
		if start == len(tail.ids) {
			return nil
		}
	}
	ids := tail.ids[start:]
	var positions map[NodeID]int
	nodes := make([]*Node, len(ids))
	failed := -1
	var decodeErr error
	var bytes int64
	// A pinned scan has no live cache hits. Its complete prior record
	// order replaces the hash table, not any record or visibility check.
	ordered := tail.cached == nil && len(tail.order) == len(ids)
	if !ordered {
		positions = make(map[NodeID]int, len(ids))
		for i, id := range ids {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			if i > 0 && tail.cached != nil && bytes < labelScanImageBytes {
				if node, ok, _ := tail.cached(id); ok {
					nodes[i] = node
					if node != nil {
						bytes += EstimateNodeReadCacheBytes(node)
					}
					continue
				}
			}
			positions[id] = i
		}
	}
	partial := bytes >= labelScanImageBytes
	if !partial {
		err := tail.readNodeRecordsInOnePass(ctx, scope, positions, func(i int, item *badger.Item) error {
			if !ordered && tail.order != nil && tail.cached == nil {
				tail.order = append(tail.order, int32(i))
			}
			node, err := tail.decode(ids[i], item, false)
			if err != nil {
				failed, decodeErr = i, err
				return ErrIterationStopped
			}
			nodes[i] = node
			if node != nil {
				bytes += EstimateNodeReadCacheBytes(node)
				if bytes >= labelScanImageBytes {
					return ErrIterationStopped
				}
			}
			return nil
		})
		if err != nil && err != ErrIterationStopped {
			return err
		}
		partial = err == ErrIterationStopped
	}
	for i, node := range nodes {
		if err := cancel.check(ctx); err != nil {
			return err
		}
		if i == failed {
			return decodeErr
		}
		if partial && node == nil {
			if _, outstanding := positions[ids[i]]; outstanding || ordered {
				if err := tail.point(ids[i], emit); err != nil {
					return err
				}
				continue
			}
		}
		if err := emit(node); err != nil {
			return err
		}
	}
	return nil
}

// readNodeRecordsInOnePass consumes the wanted positions of stored records
// in key order. A stop leaves unseen IDs in wanted for point reads.
func (tail *labelScanTail) readNodeRecordsInOnePass(ctx context.Context, scope string, wanted map[NodeID]int, read func(int, *badger.Item) error) error {
	remaining := len(wanted)
	if wanted == nil {
		remaining = len(tail.order)
	}
	if remaining == 0 {
		return nil
	}
	var cancel bulkReadCancellation
	prefix := []byte{prefixNode}
	if scope != "" {
		prefix = nodeKey(NodeID(scope))
	}
	records := tail.txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer records.Close()
	for records.Rewind(); records.Valid() && remaining > 0; records.Next() {
		if err := cancel.check(ctx); err != nil {
			return err
		}
		item := records.Item()
		var i int
		if wanted == nil {
			i = int(tail.order[len(tail.order)-remaining])
			if NodeID(item.Key()[1:]) != tail.ids[i] {
				continue
			}
		} else {
			id := NodeID(item.Key()[1:])
			var ok bool
			i, ok = wanted[id]
			if !ok {
				continue
			}
			delete(wanted, id)
		}
		remaining--
		if err := read(i, item); err != nil {
			return err
		}
	}
	if wanted == nil && remaining > 0 {
		return ErrIterationStopped
	}
	return nil
}

// recentLabelScans remembers the labels of an engine's last few filtered
// scans, and for a label one of them walked whole, the label's nodes.
type recentLabelScans struct {
	mu sync.Mutex
	// scans holds the newest first.
	scans [4]recentLabelScan
	// dense owns just one immutable tail of index IDs, never node bodies.
	dense recentLabelScan
}

// recentLabelScan is one remembered label. ids, once a scan with visibility
// has walked the whole label index, is the label's nodes in index order as
// that scan read them from a view at source. It is a copy of that walk, never
// an owner of label membership (BadgerEngine.rememberedLabelNodes).
type recentLabelScan struct {
	scope, label string
	ids          []NodeID
	order        []int32
	idBytes      int
	source       uint64
	visibility   readVisibility
	// refused, when not 0, is the view of the last scan whose images of the
	// label the node read cache refused (BadgerEngine.labelImagesRefused).
	refused uint64
}

// repeats reports whether one of the remembered scans read scope's label, and
// remembers this scan when none did.
func (recent *recentLabelScans) repeats(scope, label string) bool {
	recent.mu.Lock()
	defer recent.mu.Unlock()
	for _, scan := range recent.scans {
		if scan.label == label && scan.scope == scope {
			return true
		}
	}
	copy(recent.scans[1:], recent.scans[:len(recent.scans)-1])
	recent.scans[0] = recentLabelScan{scope: scope, label: label}
	return false
}

// refusal returns the view of the last scan whose images of scope's label
// the node read cache refused, 0 when it refused none.
func (recent *recentLabelScans) refusal(scope, label string) uint64 {
	recent.mu.Lock()
	defer recent.mu.Unlock()
	for _, scan := range recent.scans {
		if scan.label == label && scan.scope == scope {
			return scan.refused
		}
	}
	return 0
}

// refuse remembers that the node read cache refused the images a scan of
// scope's label read from a view at view.
func (recent *recentLabelScans) refuse(scope, label string, view uint64) {
	recent.mu.Lock()
	defer recent.mu.Unlock()
	for index := range recent.scans {
		if scan := &recent.scans[index]; scan.label == label && scan.scope == scope {
			scan.refused = max(scan.refused, view)
			return
		}
	}
}

// labelImagesRefused reports whether the node read cache has refused the
// query images of scope's label, and the refusal still stands.
//
// The cache refuses a label's images when they are together more than its
// byte budget (cacheFillLabelNodes). That is a fact about the label's nodes
// as the refused scan read them, not about what the cache holds, so no
// eviction or invalidation changes it. It stands while the label's nodes are
// what they were: every commit that writes a node of the label, or changes
// which nodes carry it, raises the label's floor to its own timestamp
// (issueDurableCacheScope), and a refusal made at a view below that floor is
// forgotten. The label's next scan then offers its images again.
func (b *BadgerEngine) labelImagesRefused(scope, label string) bool {
	refused := b.filteredLabelScans.refusal(scope, label)
	if refused == 0 {
		return false
	}
	b.durableCaches.mu.Lock()
	floor := b.durableCaches.labelFloor(label)
	b.durableCaches.mu.Unlock()
	return refused >= floor
}

// population returns the nodes of scope's label as a scan with visibility v
// walked them, and the view that walk read from; nil when none did.
func (recent *recentLabelScans) population(scope, label string, v readVisibility) ([]NodeID, uint64) {
	recent.mu.Lock()
	defer recent.mu.Unlock()
	for _, scan := range recent.scans {
		if scan.label == label && scan.scope == scope && scan.ids != nil && scan.visibility == v {
			return scan.ids, scan.source
		}
	}
	return nil, 0
}

// keepPopulation remembers ids as the nodes of scope's label, walked whole by
// a scan with visibility v from a view at source. The walk of a label that is
// no longer remembered is not kept, nor one older than the walk it would
// replace.
func (recent *recentLabelScans) keepPopulation(scope, label string, v readVisibility, source uint64, ids []NodeID) {
	if ids == nil {
		ids = []NodeID{}
	}
	recent.mu.Lock()
	defer recent.mu.Unlock()
	for index := range recent.scans {
		if scan := &recent.scans[index]; scan.label == label && scan.scope == scope {
			if scan.ids == nil || scan.source <= source {
				scan.ids, scan.source, scan.visibility = ids, source, v
			}
			return
		}
	}
}

// rememberedLabelNodes returns the nodes of scope's label as an earlier scan
// walked them, when that walk is still what a read at view would walk.
//
// The label index is the one owner of label membership. Every commit that
// writes a node carrying the label before or after the write (a node created,
// deleted or rewritten, a label added or removed, a transaction's commit)
// raises the label's floor to its own timestamp, inside the commit and before
// any read can see it; a commit
// whose effects are not known, such as a dropped database or a restore, raises
// every floor (issueDurableCacheScope). A remembered walk is therefore the
// label's membership exactly while its view is not below that floor. It also
// has to be no newer than the read, which would otherwise see a later
// membership than its own view holds. A transaction never reads through here:
// it reads its own view of the label, with its pending writes.
func (b *BadgerEngine) rememberedLabelNodes(scope, label string, v readVisibility, view uint64) []NodeID {
	ids, source := b.filteredLabelScans.population(scope, label, v)
	if ids != nil && b.labelWalkValid(label, source, view) {
		return ids
	}
	return nil
}

// labelWalkValid applies the same physical membership proof to both dense
// and filtered walks. Never substitute a later membership for an older read.
func (b *BadgerEngine) labelWalkValid(label string, source, view uint64) bool {
	if source > view {
		return false
	}
	b.durableCaches.mu.Lock()
	floor := b.durableCaches.labelFloor(label)
	b.durableCaches.mu.Unlock()
	return source >= floor
}

// labelCoversScope reports whether label is on at least half of the nodes in
// scope ("" is every database), by the stored node and label counts. Above
// that share a single pass over the node records costs less than a label
// index walk with one record lookup per node. labelled is how many of the
// scope's nodes carry label, or -1 when the counts could not be read.
func (b *BadgerEngine) labelCoversScope(ctx context.Context, scope, label string) (covers bool, labelled int64, err error) {
	var total int64
	if scope == "" {
		total = b.nodeCount.Load()
		labelled, err = b.namedCount(ctx, countDeltaKindLabel, "", label, false)
	} else {
		if total, err = b.entityCountByPrefix(ctx, scope, prefixNode); err == nil {
			namespace, _, _ := strings.Cut(scope, ":")
			labelled, err = b.namedCount(ctx, countDeltaKindLabel, namespace, label, true)
		}
	}
	// Failed count hints retain point lookups; cancellation still ends the read.
	if err != nil {
		return false, -1, ctx.Err()
	}
	return total > 0 && labelled*2 >= total, labelled, ctx.Err()
}
