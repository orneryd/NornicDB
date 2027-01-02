package storage

import (
	"context"
	"errors"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"

	"github.com/orneryd/hbdb"
)

const (
	// nodeSelectionWorkers is how many goroutines read one selection at most,
	// the caller's among them.
	nodeSelectionWorkers = 8
	// nodeSelectionAlone is how many records a read gets no help with. They are counted when
	// the caller has taken its first range, so it reads up to 1,536 alone.
	nodeSelectionAlone = 1024
	// A worker takes a range of the ordered records at a time: at most
	// nodeSelectionRange, less when that leaves too few ranges to share out.
	nodeSelectionRange = 4096
	// nodeSelectionCheckBytes is how much a worker unpacks at most before it asks again
	// whether the reads may have helpers.
	nodeSelectionCheckBytes = 1 << 20
	// A helper hands its nodes to the caller in batches of at most this many
	// nodes, or of about this many stored bytes.
	nodeSelectionBatchNodes = 256
	nodeSelectionBatchBytes = 256 << 10
)

// nodeSelectionHelpers counts the goroutines that help the process's selection
// reads. Together they are at most half as many as Go may run at once, so that
// large searches side by side share them and leave room for other work.
var nodeSelectionHelpers helperPool

// helperPool says how many helpers a read may have, and for how long.
//
// What a read unpacks is garbage at once. What is allocated while a garbage collection runs
// stays until the next one, so several goroutines that unpack meanwhile leave the process
// with up to two thirds more memory than one. Helpers therefore read only while none is due:
// when one is, they give back what they have not read and end, and the caller goes on alone.
// Once the garbage is gone it takes helpers again. This is a check now and then, not a
// guarantee: a helper goes on until it asks again and has handed over its last nodes.
type helperPool struct {
	busy atomic.Int64
	// due is collectionDue, unless a test sets it.
	due func() bool
}

// take reserves helpers for a read that has count records left and helping helpers
// already. It never waits: a read that gets none goes on alone.
func (p *helperPool) take(count, helping int) int {
	wanted := int64(min(nodeSelectionWorkers-1-helping, count/nodeSelectionAlone))
	if count <= nodeSelectionAlone {
		return 0
	}
	return p.takeAvailable(wanted)
}

func (p *helperPool) takeAvailable(wanted int64) int {
	if wanted <= 0 || p.busy.Load() >= p.limit() || p.pausing() {
		return 0
	}
	for {
		busy := p.busy.Load()
		taken := min(wanted, p.limit()-busy)
		if taken <= 0 {
			return 0
		}
		if p.busy.CompareAndSwap(busy, busy+taken) {
			return int(taken)
		}
	}
}

func (p *helperPool) limit() int64 { return int64(runtime.GOMAXPROCS(0) / 2) }

// give returns one helper.
func (p *helperPool) give() { p.busy.Add(-1) }

// pausing reports whether helpers have to end now.
func (p *helperPool) pausing() bool {
	if p.due != nil {
		return p.due()
	}
	return collectionDue()
}

// collectionDue reports whether a garbage collection may be running or will begin soon: the
// heap has grown half of the way from what the last one left alive to its goal, which GOGC
// and GOMEMLIMIT set. A growing heap makes Go begin none before seven tenths of it
// (minTriggerRatioNum in runtime/mgcpacer.go). The rest is for the helpers to end in: what
// one still allocates when a collection has begun counts as alive and raises the next goal.
// A collection that is due by time, or that someone asks for, can begin at any moment.
// Garbage that has not been swept yet still counts as heap.
func collectionDue() bool {
	samples := [...]metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/gc/heap/goal:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples[:])
	live, goal, used := samples[0].Value.Uint64(), samples[1].Value.Uint64(), samples[2].Value.Uint64()
	return goal <= live || used > live+(goal-live)/2
}

// nodeSelectionWorker reads ranges of one selection's records through a
// transaction, a decoder and a point reader of its own.
type nodeSelectionWorker struct {
	*nodeSelectionRead
	txn        *badger.Txn
	scope      string
	answer     func(position int, node *Node) error
	filterItem func(int, *badger.Item) error
	cancel     bulkReadCancellation
	// decoder keeps the property names of this read's snapshot.
	decoder projectedNodeDecoder
	point   badger.PointReader
	key     []byte
	// itemBytes is about how much of the record being answered was read.
	itemBytes int64
	// ends is asked after every nodeSelectionCheckBytes of the unpacked ones and says
	// whether the worker leaves the rest of its range to others.
	ends              func() bool
	unpacked, checked int64
}

// pauses counts the bytes of a record that was unpacked.
func (w *nodeSelectionWorker) pauses(item *badger.Item) bool {
	w.unpacked += item.EstimatedSize()
	if w.ends == nil || w.unpacked-w.checked < nodeSelectionCheckBytes {
		return false
	}
	w.checked = w.unpacked
	return w.ends()
}

func (r *nodeSelectionRead) worker(txn *badger.Txn, scope string, answer func(int, *Node) error) *nodeSelectionWorker {
	return &nodeSelectionWorker{nodeSelectionRead: r, txn: txn, scope: scope, answer: answer,
		decoder: projectedNodeDecoder{b: r.engine, txn: txn, include: r.include, stripNamed: !r.bindProjectionSource && projectionHydration(nodeItemBodyOnly, r.include) == nodeItemBodyOnly}}
}

type selectedNode struct {
	position int
	node     *Node
}

// selectionRanges are the ordered records of a read that nobody has begun to read.
type selectionRanges struct {
	mu      sync.Mutex
	records []selectedNodeRecord
	size    int
	// back are the ends of ranges that a helper has left.
	back [][]selectedNodeRecord
}

// take is the next range, nil when there is none.
func (l *selectionRanges) take() []selectedNodeRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	if last := len(l.back) - 1; last >= 0 {
		part := l.back[last]
		l.back = l.back[:last]
		return part
	}
	part := l.records[:min(l.size, len(l.records))]
	l.records = l.records[len(part):]
	if len(part) == 0 {
		return nil
	}
	return part
}

func (l *selectionRanges) giveBack(part []selectedNodeRecord) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.back = append(l.back, part)
}

func (l *selectionRanges) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := len(l.records)
	for _, part := range l.back {
		count += len(part)
	}
	return count
}

// readShared reads the ordered records in ranges, which the caller shares with helpers
// as long as there are some (helperPool). The caller alone hands the nodes to the
// visitor, its helpers' as they come.
func (r *nodeSelectionRead) readShared(ctx context.Context, txn *badger.Txn, records []selectedNodeRecord, scope string) error {
	left := &selectionRanges{records: records, size: min(nodeSelectionRange, max(nodeSelectionAlone/2, len(records)/(4*nodeSelectionWorkers)))}
	work, stop := context.WithCancelCause(ctx)
	batches := make(chan []selectedNode, 4*nodeSelectionWorkers)
	var running sync.WaitGroup
	var helping atomic.Int64
	var panicked atomic.Pointer[any]
	// Whatever ends the read, the helpers' transactions end before its view does,
	// and a helper's panic is the caller's.
	defer func() {
		stop(nil)
		running.Wait()
		if value := panicked.Load(); value != nil {
			panic(*value)
		}
	}()
	readTs := txn.ReadTs()
	recruit := func() {
		helpers := nodeSelectionHelpers.take(left.count(), int(helping.Load()))
		helping.Add(int64(helpers))
		for range helpers {
			running.Go(func() {
				defer func() {
					if value := recover(); value != nil {
						panicked.Store(&value)
						stop(nil)
					}
					helping.Add(-1)
					nodeSelectionHelpers.give()
				}()
				if err := recoverBadgerClosedPanic(func() error { return r.help(work, readTs, scope, left, batches) }); err != nil {
					stop(err)
				}
			})
		}
	}
	err := r.shareRead(work, txn, scope, left, recruit, batches, &running)
	if canceled := ctx.Err(); canceled != nil {
		return canceled
	}
	if work.Err() != nil {
		return context.Cause(work) // what stopped the others, not that they stopped
	}
	return err
}

// shareRead is the caller's part: it reads ranges, and answers with its own nodes
// and, after each of them, with those the helpers have sent, so that no helper
// waits for the end of a range.
func (r *nodeSelectionRead) shareRead(ctx context.Context, txn *badger.Txn, scope string, left *selectionRanges, recruit func(), batches <-chan []selectedNode, running *sync.WaitGroup) error {
	answer := func(batch []selectedNode) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, selected := range batch {
			if err := r.answer(selected.position, selected.node); err != nil {
				return err
			}
		}
		return nil
	}
	sent := func() error {
		for waiting := len(batches); waiting > 0; waiting-- {
			if err := answer(<-batches); err != nil {
				return err
			}
		}
		return nil
	}
	own := r.worker(txn, scope, func(position int, node *Node) error {
		if err := r.answer(position, node); err != nil {
			return err
		}
		return sent()
	})
	own.ends = func() bool { recruit(); return false }
	for left.count() > 0 {
		for part := left.take(); part != nil; part = left.take() {
			recruit()
			if _, err := own.read(ctx, part); err != nil {
				return err
			}
		}
		ended := make(chan struct{})
		go func() { running.Wait(); close(ended) }()
		for waiting := true; waiting; {
			select {
			case batch := <-batches:
				if err := answer(batch); err != nil {
					return err
				}
			case <-ended:
				waiting = false
			}
		}
		if err := sent(); err != nil {
			return err
		}
		// A helper that had to end may have left a part of its range.
	}
	return nil
}

// help reads ranges until none is left, or until helpers have to end, and sends their
// nodes to the caller.
func (r *nodeSelectionRead) help(ctx context.Context, readTs uint64, scope string, left *selectionRanges, batches chan<- []selectedNode) error {
	txn := r.db.newTxnAt(readTs, false)
	defer txn.Discard()
	var batch []selectedNode
	send := func() error {
		if len(batch) == 0 {
			return nil
		}
		select {
		case batches <- batch:
			batch = nil
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	worker := r.worker(txn, scope, nil)
	worker.ends = nodeSelectionHelpers.pausing
	bytes := int64(0)
	worker.answer = func(position int, node *Node) error {
		if batch == nil {
			batch, bytes = make([]selectedNode, 0, nodeSelectionBatchNodes), 0
		}
		batch, bytes = append(batch, selectedNode{position: position, node: node}), bytes+worker.itemBytes
		if len(batch) < nodeSelectionBatchNodes && bytes < nodeSelectionBatchBytes {
			return nil
		}
		return send()
	}
	for part := left.take(); part != nil; part = left.take() {
		rest, err := worker.read(ctx, part)
		if err != nil {
			return err
		}
		if len(rest) > 0 {
			left.giveBack(rest)
			break
		}
		if nodeSelectionHelpers.pausing() {
			break
		}
	}
	return send()
}

// read reads ordered records: by a pass beside them while that is worth it, and
// what is left with one lookup each. rest is what it has not read when it had to end.
func (w *nodeSelectionWorker) read(ctx context.Context, records []selectedNodeRecord) (rest []selectedNodeRecord, err error) {
	if !w.lookups.Load() {
		var paused bool
		if records, paused, err = w.readRecords(ctx, records); err != nil || paused {
			return records, err
		}
		if len(records) > 0 {
			w.lookups.Store(true) // the ranges after this one are no denser
		}
	}
	// An item is used up before the next lookup, as one of the pass is.
	for index, record := range records {
		if err := w.cancel.check(ctx); err != nil {
			return records[index:], err
		}
		w.key = writtenBodyKey(w.key[:0], prefixNode, string(w.ids[record.position]))
		item, err := w.point.Get(w.txn, w.key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return records[index:], err
		}
		if err := w.deliver(ctx, record.position, item); err != nil {
			return records[index:], err
		}
		if w.pauses(item) {
			return records[index+1:], nil
		}
	}
	return nil, nil
}

// readRecords walks the scope's node records once beside the ordered selection.
// The size of the records between the selected ones shows only on the way. When
// stepping over them has cost more than lookups would have, the walk ends, and
// the selected records it has not reached are returned. paused is whether it ended
// because the worker has to.
func (w *nodeSelectionWorker) readRecords(ctx context.Context, records []selectedNodeRecord) (left []selectedNodeRecord, paused bool, err error) {
	it := w.txn.NewIterator(badgerPrefixIteratorOptions(nodeKey(NodeID(w.scope))))
	defer it.Close()
	it.Seek(nodeKey(w.ids[records[0].position]))
	passed, spare := 0, int64(labelScanPointLookups*nodeSelectionPassShare)
	delivered := false // the record the walk stands on, so that leaving it costs nothing
	for len(records) > 0 && it.Valid() {
		if err := w.cancel.check(ctx); err != nil {
			return records, false, err
		}
		item := it.Item()
		stored, wanted := item.Key()[1:], w.ids[records[0].position]
		switch {
		case string(stored) == string(wanted):
			// The walk stays on this record: the ID can be selected again.
			if err := w.deliver(ctx, records[0].position, item); err != nil {
				return records, false, err
			}
			pauses := !delivered && w.pauses(item)
			records, passed, spare, delivered = records[1:], 0, spare+nodeSelectionPassShare, true
			if pauses {
				return records, true, nil
			}
		case string(stored) > string(wanted):
			records, spare = records[1:], spare+nodeSelectionPassShare // no record of this node
		case spare <= 0:
			return records, false, nil
		case passed == nodeSelectionSeekAfter:
			it.Seek(nodeKey(wanted))
			passed = 0
		case delivered:
			it.Next()
			delivered = false
		default:
			if w.pauses(item) {
				return records, true, nil
			}
			spare -= 1 + item.EstimatedSize()/nodeSelectionStepBytes
			it.Next()
			passed++
		}
	}
	return nil, false, ctx.Err()
}

// deliver answers with what the selection asked of one stored record, unless the
// visibility policy hides its node.
func (w *nodeSelectionWorker) deliver(ctx context.Context, position int, item *badger.Item) error {
	if w.filterItem != nil {
		return w.filterItem(position, item)
	}
	filtered := w.visibility == visibleRead && w.engine.visibilityFiltered()
	w.itemBytes = 0
	if w.presence && !filtered {
		return w.answer(position, nil)
	}
	w.itemBytes = item.EstimatedSize()
	id := w.ids[position]
	var node *Node
	var err error
	if filtered || w.properties == nil {
		// The policy scores the whole stored body, whatever the caller reads.
		hydration := nodeItemQueryMetadata
		if w.presence || w.properties != nil {
			hydration = projectionHydration(nodeItemBodyOnly, w.include)
		}
		admission := nodeBodyCacheNoAdmit
		if w.admit && (w.keep || w.properties == nil && !w.presence) {
			admission = nodeBodyCacheAdmit
		}
		node, err = w.engine.readNodeItemInTxn(w.txn, item, id, hydration, admission, false, nil)
		if err == nil {
			w.markKept(w.txn, item, id)
			if w.engine.filterEntityByDecay(w.visibility, node, w.now) {
				return nil
			}
			node = w.selected(node)
		}
	} else {
		node, err = w.engine.readProjectedNodeItemWithScan(w.txn, item, id, w.properties, w.include, nodeBodyDetached, &w.decoder, false)
		if err == nil && w.keep && w.admit && item.ExpiresAt() == 0 {
			// The cache takes a copy of the selected properties.
			w.engine.cacheStoreNodeBody(id, item.Version(), node, w.txn.ReadTs(), w.properties)
			w.markKept(w.txn, item, id)
		}
	}
	if err != nil {
		return storedNodeScanError(ctx, id, err)
	}
	if w.bindProjectionSource {
		w.engine.bindNodeReadSource(node, id, item.Version())
	}
	return w.answer(position, node)
}
