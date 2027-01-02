package storage

import (
	"bytes"
	"container/heap"
	"context"
	"maps"
	"sync"

	"github.com/orneryd/hbdb"
)

// pendingEmbeddingCandidates is a derived key catalog, not a second durable
// queue. The existing pending markers remain authoritative: every candidate
// is checked in the finder's transaction before its node is returned. Loading
// the catalog once avoids repeatedly walking old marker versions/tombstones
// when a fresh Badger iterator rewinds (and prefetches a second live item).
type pendingEmbeddingCandidates struct {
	// mu is held by a search, also while that commits and waits for the gates of the store. So
	// whoever waits for mu holds no lock of the store, and a publication never waits for it:
	// publications put their additions into arrived, whose lock is held only for that.
	mu         contextRWMutex
	arrivedMu  sync.Mutex
	arrived    map[NodeID]struct{}
	collecting bool // from the first load on; before it, the index has them
	loaded     bool
	generation uint64
	ids        pendingEmbeddingHeap
	members    map[NodeID]struct{}
	admits     func(NodeID) bool // of the search in progress; nil admits all databases
	// A verified empty snapshot is reusable only while the authoritative
	// commit timestamp and invalidation generation are unchanged. Hint loss
	// cannot hide a new durable marker: its commit advances the timestamp.
	emptyVerified bool
	emptyReadTs   uint64
}

type pendingEmbeddingHeap []NodeID

// EmbeddingDatabaseFilter asks Admits for one ID of a database and lets the answer serve
// all of them, while the IDs come in order. It copies no other ID, as very many can wait.
type EmbeddingDatabaseFilter struct {
	Admits   func(NodeID) bool // nil admits all
	database []byte            // of the last ID, with its colon; empty if that had none
	admitted bool
}

func (f *EmbeddingDatabaseFilter) Allows(id []byte) bool {
	if len(f.database) == 0 || !bytes.HasPrefix(id, f.database) {
		f.database = nil
		if name, _, qualified := ParseDatabasePrefix(string(id)); qualified {
			f.database = []byte(name + ":")
		}
		f.admitted = f.Admits == nil || f.Admits(NodeID(id))
	}
	return f.admitted
}

// skip moves an iterator over the pending index past the database of the last ID.
func (f *EmbeddingDatabaseFilter) skip(it *badger.Iterator) {
	if len(f.database) == 0 {
		it.Next()
		return
	}
	past := append([]byte{prefixPendingEmbed}, f.database...)
	past[len(past)-1]++ // the colon: behind every ID of this database
	it.Seek(past)
}

func (h pendingEmbeddingHeap) Len() int           { return len(h) }
func (h pendingEmbeddingHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h pendingEmbeddingHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *pendingEmbeddingHeap) Push(x any)        { *h = append(*h, x.(NodeID)) }
func (h *pendingEmbeddingHeap) Pop() any {
	old := *h
	last := len(old) - 1
	id := old[last]
	old[last] = ""
	*h = old[:last]
	return id
}

func (p *pendingEmbeddingCandidates) add(id NodeID) {
	if _, exists := p.members[id]; exists {
		return
	}
	if p.members == nil {
		p.members = make(map[NodeID]struct{})
	}
	p.members[id] = struct{}{}
	p.emptyVerified = false
	heap.Push(&p.ids, id)
}

func (p *pendingEmbeddingCandidates) removeFirst() {
	id := heap.Pop(&p.ids).(NodeID)
	delete(p.members, id)
	if len(p.ids) == 0 {
		p.ids = nil
		p.members = nil
		p.emptyVerified = false
	}
}

// takeArrived runs under mu and adds what was published since.
func (p *pendingEmbeddingCandidates) takeArrived() {
	p.arrivedMu.Lock()
	arrived := p.arrived
	p.arrived, p.collecting = nil, true
	p.arrivedMu.Unlock()
	if p.loaded {
		for id := range arrived {
			p.add(id)
		}
	}
}

// load runs under mu, after takeArrived: an addition that its snapshot misses is
// published later, and arrives for the next search. Failed
// loads leave the catalog unloaded and can be retried. It passes over the databases that
// p.admits refuses, without reading their markers.
func (p *pendingEmbeddingCandidates) load(ctx context.Context, b *BadgerEngine) error {
	generation := b.pendingCandidatesGeneration.Load()
	if p.loaded && p.generation == generation && len(p.ids) > 0 {
		return nil
	}
	var ids pendingEmbeddingHeap
	var members map[NodeID]struct{}
	var readTs uint64
	filter := EmbeddingDatabaseFilter{Admits: p.admits}
	refused := false
	err := b.withView(func(txn *badger.Txn) error {
		readTs = txn.ReadTs()
		if p.loaded && p.generation == generation && p.emptyVerified && p.emptyReadTs == readTs {
			return nil
		}
		prefix := []byte{prefixPendingEmbed}
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			for it.Valid() && len(it.Item().Key()) > 1 && !filter.Allows(it.Item().Key()[1:]) {
				refused = true
				filter.skip(it)
			}
			if !it.Valid() {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			key := it.Item().Key()
			if len(key) <= 1 {
				continue
			}
			id := NodeID(key[1:])
			if members == nil {
				members = make(map[NodeID]struct{})
			}
			ids = append(ids, id)
			members[id] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return err
	}
	p.ids, p.members, p.loaded = ids, members, true
	p.generation = generation
	p.emptyVerified = len(ids) == 0 && !refused
	p.emptyReadTs = readTs
	heap.Init(&p.ids)
	return nil
}

func (w *batchWriter) writeStagedPut(ctx context.Context, b *BadgerEngine, key string, value []byte) error {
	return w.write(ctx, func(txn *badger.Txn) error {
		if err := txn.SetString(key, value); err != nil {
			return err
		}
		recordPendingEmbeddingKey(b, txn, key)
		return nil
	})
}

// Byte and immutable string keys use the same pending marker recognition and
// journal. Record a hint only after the Badger transaction accepts the write.
// Track only hints until commit: rollbacks never publish candidates. Deletes
// need no journal: point validation discards a stale candidate once, without
// another range scan. Keeping hints on out-of-order commit tails is safe for
// the same reason (a later delete always wins in the durable index).
func recordPendingEmbeddingKey[K ~string | ~[]byte](b *BadgerEngine, txn *badger.Txn, key K) {
	if len(key) <= 1 || key[0] != prefixPendingEmbed {
		return
	}
	id := NodeID(key[1:])
	journal, ok := b.pendingEmbeddingAdds.Load(txn)
	if !ok {
		journal = make(map[NodeID]struct{})
		b.pendingEmbeddingAdds.Store(txn, journal)
	}
	journal.(map[NodeID]struct{})[id] = struct{}{}
}

func (cw *commitWriter) collectPendingEmbeddingAdds(txn *badger.Txn) {
	value, ok := cw.engine.pendingEmbeddingAdds.LoadAndDelete(txn)
	if !ok {
		return
	}
	if cw.pendingEmbeddingIDs == nil {
		cw.pendingEmbeddingIDs = make(map[NodeID]struct{})
	}
	for id := range value.(map[NodeID]struct{}) {
		cw.pendingEmbeddingIDs[id] = struct{}{}
	}
}

func (cw *commitWriter) publishPendingEmbeddingAdds() {
	if len(cw.pendingEmbeddingIDs) == 0 {
		return
	}
	p := &cw.engine.pendingCandidates
	p.arrivedMu.Lock()
	defer p.arrivedMu.Unlock()
	switch {
	case !p.collecting:
	case p.arrived == nil:
		p.arrived = cw.pendingEmbeddingIDs
	default:
		maps.Copy(p.arrived, cw.pendingEmbeddingIDs)
	}
	cw.pendingEmbeddingIDs = nil
}

// discard also releases unpublished hints when an engine write fails before
// finish. Explicit transactions release theirs through abort below.
func (cw *commitWriter) discard() {
	if cw.positionalCountsHeld {
		cw.positionalCountsHeld = false
		cw.engine.edgeTypeCountWriteMu.Unlock()
	}
	cw.releaseLargeTurn()
	cw.engine.pendingEmbeddingAdds.Delete(cw.txn)
	cw.batchWriter.discard()
}

// Close has drained helper transactions before releasing the cache. Take this
// lock outside b.mu: a finder already holding it may still check closed state.
func (b *BadgerEngine) releasePendingEmbeddingCandidates() {
	p := &b.pendingCandidates
	p.mu.Lock()
	p.ids = nil
	p.members = nil
	p.loaded = false
	p.arrivedMu.Lock()
	p.arrived, p.collecting = nil, false
	p.arrivedMu.Unlock()
	p.mu.Unlock()
	b.pendingEmbeddingAdds.Clear()
}
