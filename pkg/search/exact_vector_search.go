package search

import (
	"container/heap"
	"context"
	"errors"
	"maps"
	gomath "math"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// An exact vector search makes one pass over all vectors and one selection,
// whether the vectors are in memory or in the vector file:
//
//   - The pass gives each vector an upper bound of its score, by one fast dot
//     product with its normalized copy, or with its int8 code when the file does not
//     fit in memory (vectorRowCodes). It keeps the vectors that can reach
//     spec.MinScore, by their place, and looks nothing up.
//   - The selection takes them best bound first, as far as hits are needed. Only
//     for these it looks up the node, whether the vector represents it for the
//     query, and the exact score.
//
// The score comes from the vector as the index has it: the vector itself, or its
// normalized copy when that stands for it (rawVectorNeeded). The file has
// normalized copies only, so for a vector of another length the stored node gives
// the score. Nodes with equal scores come in the order of their IDs.
//
// Writes go on during a search, and the index applies a write some time after its
// COMMIT. A hit comes as a whole from one of two images of its node, never from both:
//
//   - The index's entries. changedNodes tells when they no longer are what the
//     search has seen: it has the nodes whose write waited when the search began,
//     and those written since. These are scored from the stored node instead.
//   - One read of the stored node. It gives the score, the label, the verdict of
//     the filter and the node that is returned (SearchOptions.HitImage). A search
//     with a filter or with HitImage takes each hit it gives out from such a read,
//     so it needs no notice of a write for that.
//
// So a write that was committed before the search is in its answer; of a later one
// the answer has the state before or after, and a node that is a hit in both is
// never missing.

// exactVectors are the vectors an exact search goes over. at is where a vector is.
type exactVectors[at any] interface {
	// sweep calls visit with each vector's normalized copy or with its code, which are
	// borrowed until visit returns, and its length (vectorRowLengths). Both are nil
	// when the copy cannot be read. visit returns whether the search may need the
	// vector; it needs most vectors at most.
	sweep(ctx context.Context, most int, visit func(place at, normalized []float32, code rowCode, length float32) (needed bool)) error
	// keys appends the entry keys of the vectors at places of the last sweep.
	keys(keys []vectorEntryID, places []exactBound[at]) ([]vectorEntryID, error)
	// score calls score with the vector at each place that the index can score
	// without the stored node. After a pass over codes it calls sharpen with the
	// normalized copy and the length of the others, of all when byNode is set.
	score(ctx context.Context, places []at, byNode bool, score func(i int, vec []float32), sharpen func(i int, normalized []float32, length float32)) error
}

// errVectorsMoved ends an exact search whose places are no longer valid, because
// the vector file was compacted meanwhile. It is begun again.
var errVectorsMoved = errors.New("search: the vector file was replaced during the search")

// exactBlock is how many vectors one step of an exact search handles. The locks
// that a COMMIT needs are held for one step at a time.
const exactBlock = 1024

// exactSearchHook runs, for tests, before each step of an exact search ("pass",
// "nodes" for the list of all nodes) and between the pass and the selection
// ("selection"). No lock is held then.
var exactSearchHook func(stage string)

// exactStep is called between two steps, without a lock.
func exactStep(ctx context.Context, stage string) error {
	if exactSearchHook != nil {
		exactSearchHook(stage)
	}
	return ctx.Err()
}

type exactBound[at any] struct {
	place at
	bound float32
}

// boundHeap has the highest bound on top.
type boundHeap[at any] []exactBound[at]

func (h boundHeap[at]) Len() int           { return len(h) }
func (h boundHeap[at]) Less(i, j int) bool { return h[i].bound > h[j].bound }
func (h boundHeap[at]) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *boundHeap[at]) Push(x any)        { *h = append(*h, x.(exactBound[at])) }
func (h *boundHeap[at]) Pop() any {
	last := len(*h) - 1
	top := (*h)[last]
	*h = (*h)[:last]
	return top
}

// exactHit is a node with the score of one of its vectors, or of all.
type exactHit struct {
	id    string
	score float64
	// again is set when the node can be found once more by another vector.
	again bool
	// whole is set when the score is that of the stored node, not of one vector.
	// It is the one of read number version.
	whole   bool
	version int
	// image is that stored node, as long as it is kept (keep).
	image *storage.Node
}

// before is the order of the hits: the higher score first, and among equal
// scores the lower ID.
func (h exactHit) before(other exactHit) bool {
	return h.score > other.score || h.score == other.score && h.id < other.id
}

func (h exactHit) compare(other exactHit) int {
	switch {
	case h.before(other):
		return -1
	case other.before(h):
		return 1
	}
	return 0
}

type hitHeap []exactHit

func (h hitHeap) Len() int           { return len(h) }
func (h hitHeap) Less(i, j int) bool { return h[i].before(h[j]) }
func (h hitHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *hitHeap) Push(x any)        { *h = append(*h, x.(exactHit)) }
func (h *hitHeap) Pop() any {
	last := len(*h) - 1
	top := (*h)[last]
	(*h)[last] = exactHit{}
	*h = (*h)[:last]
	return top
}

// exactSearch is one exact search.
type exactSearch[at any] struct {
	service    *Service
	vectors    exactVectors[at]
	prepared   cypherVectorQuery
	spec       VectorQuerySpec
	vectorName string
	// byNode takes every score from the stored node, as the client may see it.
	byNode bool
	// admits is the filter. returns is set when the hits are to have their nodes.
	admits  func(node *storage.Node) (bool, error)
	returns bool

	// bounds are the vectors not looked at yet. nodes are the nodes that only their
	// stored values can score, a heap with the bound as the score.
	bounds boundHeap[at]
	nodes  hitHeap
	// whole are the nodes to be scored as a whole from the start.
	whole map[string]int
	// known are the hits found and not given out yet, a heap once ordered is set.
	known   hitHeap
	ordered bool
	read    map[string]int // nodes scored as a whole, with the number of the read
	changed *changedNodes
	images  int  // how many of known have an image
	learned bool // a length that the saved file lacks
	counter *queryprofile.ReadCounter
	// normalized is the query of length 1.
	normalized []float32
}

// sweep makes the pass.
func (e *exactSearch[at]) sweep(ctx context.Context) error {
	e.normalized = vector.Normalize(e.prepared.query)
	usable := normalizesInFloat32(e.prepared.length)
	var coded *codedQuery
	return e.vectors.sweep(ctx, e.spec.end(), func(place at, normalized []float32, code rowCode, length float32) bool {
		bound := math.Inf(1)
		if usable && code != nil {
			if coded == nil {
				coded = newCodedQuery(e.normalized)
			}
			_, highest := coded.product(code, func(highest float64) bool { return e.spec.reaches(e.prepared.rowBound(highest, length)) })
			bound = e.prepared.rowBound(highest, length)
		} else if usable && normalized != nil {
			bound = e.copyBound(normalized, length)
		}
		if !e.spec.reaches(bound) {
			return false
		}
		e.bounds = append(e.bounds, exactBound[at]{place: place, bound: atLeast32(bound)})
		return true
	})
}

// copyBound is the bound that the normalized copy of a vector of this length gives.
// Without a length only the copy itself can tell whether it has the direction of its
// vector: it has length 1 then.
func (e *exactSearch[at]) copyBound(normalized []float32, length float32) float64 {
	if length == 0 && !hasUnitLength(normalized) {
		return math.Inf(1)
	}
	return e.prepared.rowBound(float64(vector.DotProductSIMD(e.normalized, normalized)), length)
}

// atLeast32 is the lowest float32 that is not below x.
func atLeast32(x float64) float32 {
	near := float32(x)
	if float64(near) < x {
		return gomath.Nextafter32(near, float32(math.Inf(1)))
	}
	return near
}

// hits makes the selection after a sweep. A hit before the page (Offset) takes its
// place by the same rules as one of the page, but its node is read only for a filter,
// and only its ID and score are kept.
func (e *exactSearch[at]) hits(ctx context.Context) ([]VectorQueryHit, error) {
	for id := range e.whole {
		if err := e.scoreNode(ctx, id); err != nil {
			return nil, err
		}
	}
	for id := range e.changed.all() {
		if _, listed := e.whole[id]; listed {
			continue
		}
		if e.whole != nil && e.spec.Label != "" {
			// The client may not see every node. A write elsewhere in the graph
			// must not show in what its search reads.
			if labeled, err := e.service.waitsWithLabel(ctx, id, e.spec.Label); err != nil {
				return nil, err
			} else if !labeled {
				continue
			}
		}
		if err := e.scoreNode(ctx, id); err != nil {
			return nil, err
		}
	}
	var hits []VectorQueryHit
	// emitted has the nodes given out that can come again: those with again, and
	// all once a node was changed.
	var emitted map[string]struct{}
	emit := func(id string) {
		if emitted == nil {
			emitted = make(map[string]struct{})
		}
		emitted[id] = struct{}{}
	}
	complete, inOrder := false, true
	heaped, sorted, late := false, false, false
	// takeLate prepares known for a hit that comes when the list may be sorted: a
	// sorted list is a heap too.
	takeLate := func() {
		if sorted {
			sorted, late, e.ordered = false, true, true
		}
	}
	for end := e.spec.end(); len(hits) < end; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if all := len(e.bounds)+len(e.nodes) == 0; all && !sorted && !late {
			// Nothing is added any more: a sorted list gives out many hits faster.
			slices.SortFunc(e.known, exactHit.compare)
			sorted = true
		} else if !sorted && !e.ordered {
			heap.Init(&e.known)
			e.ordered = true
		}
		// A vector or a node whose bound equals the next score is looked at first:
		// it can have that score and a lower ID.
		if len(e.nodes) > 0 && (len(e.bounds) == 0 || heaped && !(e.nodes[0].score < float64(e.bounds[0].bound))) &&
			(len(e.known) == 0 || !(e.nodes[0].score < e.known[0].score)) {
			if err := e.scoreNode(ctx, heap.Pop(&e.nodes).(exactHit).id); err != nil {
				return nil, err
			}
			continue
		}
		if len(e.bounds) > 0 && (!heaped || len(e.known) == 0 || !(float64(e.bounds[0].bound) < e.known[0].score)) {
			needed := max(end-len(hits), 64)
			if needed >= len(e.bounds) {
				rest := e.bounds
				e.bounds = nil
				if err := e.resolve(ctx, rest); err != nil {
					return nil, err
				}
				continue
			}
			if !heaped {
				heap.Init(&e.bounds)
				heaped = true
			}
			best := make([]exactBound[at], 0, needed)
			for range needed {
				best = append(best, heap.Pop(&e.bounds).(exactBound[at]))
			}
			if err := e.resolve(ctx, best); err != nil {
				return nil, err
			}
			continue
		}
		if len(e.known) == 0 {
			break
		}
		next := e.known[0]
		if sorted {
			e.known = e.known[1:]
		} else {
			heap.Pop(&e.known)
		}
		if next.image != nil {
			e.images--
		}
		if version, done := e.read[next.id]; done && !(next.whole && next.version == version) {
			continue // the stored node has decided
		}
		if !next.whole && e.changed.count(next.id) != 0 {
			takeLate()
			if err := e.scoreNode(ctx, next.id); err != nil {
				return nil, err
			}
			continue
		}
		if !complete && e.changed.any.Load() {
			complete = true
			for _, hit := range hits {
				emit(hit.ID)
			}
		}
		if _, done := emitted[next.id]; done {
			continue
		}
		returned := e.returns && len(hits) >= e.spec.Offset
		if (e.admits != nil || returned) && next.image == nil {
			stored, err := e.readNode(ctx, next.id)
			if err != nil {
				return nil, err
			}
			if !e.isHit(stored.score) {
				continue
			}
			if stored.score != next.score { // written meanwhile: it has another place
				takeLate()
				e.keep(stored)
				continue
			}
			next = stored
		}
		if e.admits != nil {
			if ok, err := e.admits(next.image); err != nil {
				return nil, err
			} else if !ok {
				continue
			}
		}
		if next.again || complete {
			emit(next.id)
		}
		if len(hits) > e.spec.Offset {
			last := hits[len(hits)-1]
			inOrder = inOrder && !next.before(exactHit{id: last.ID, score: last.Score})
		}
		hit := VectorQueryHit{ID: next.id, Score: next.score}
		if returned {
			hit.Node = next.image
		}
		hits = append(hits, hit)
	}
	if err := ctx.Err(); err != nil { // also when it came during the last filter
		return nil, err
	}
	hits = hits[min(e.spec.Offset, len(hits)):]
	if !inOrder { // a node got a higher score by a write
		slices.SortFunc(hits, func(a, b VectorQueryHit) int {
			return exactHit{id: a.ID, score: a.Score}.compare(exactHit{id: b.ID, score: b.Score})
		})
	}
	return hits, nil
}

// resolve looks up the nodes that the vectors represent for the query, and scores
// those that the index can score.
func (e *exactSearch[at]) resolve(ctx context.Context, bounds []exactBound[at]) error {
	type candidate struct {
		exactHit
		scored bool
		// others is set when the node has vectors of further sources, which
		// represent it when none of the first can.
		others bool
	}
	if len(bounds) > len(e.known) {
		e.ordered = false // cheaper than to insert them one by one
	}
	places := make([]at, 0, min(len(bounds), exactBlock))
	found := make([]candidate, 0, cap(places))
	keys := make([]vectorEntryID, 0, cap(places))
	for start := 0; start < len(bounds); start += exactBlock {
		if err := ctx.Err(); err != nil {
			return err
		}
		block := bounds[start:min(start+exactBlock, len(bounds))]
		places, found = places[:0], found[:0]
		var err error
		if keys, err = e.vectors.keys(keys[:0], block); err != nil {
			return err
		}
		s := e.service
		var changed []string
		s.indexMu.RLock()
		s.mu.RLock()
		for i, entry := range keys {
			key := entry.entryKeyString()
			id, ok := vectorEntryOwner(key)
			if !ok {
				continue
			}
			if e.changed.count(id) != 0 {
				changed = append(changed, id)
				continue
			}
			if vectors, others, represents := s.representsNodeLocked(id, key, e.spec, e.vectorName); represents {
				places = append(places, block[i].place)
				found = append(found, candidate{exactHit: exactHit{id: id, score: float64(block[i].bound), again: vectors > 1}, others: others})
			}
		}
		s.mu.RUnlock()
		s.indexMu.RUnlock()
		for _, id := range changed {
			if err := e.scoreNode(ctx, id); err != nil {
				return err
			}
		}
		if err := e.vectors.score(ctx, places, e.byNode, func(i int, vec []float32) {
			score := e.prepared.hitScore(vec)
			if found[i].others && math.IsInf(score, -1) {
				return // the whole node tells
			}
			found[i].scored = true
			e.keep(exactHit{id: found[i].id, again: found[i].again, score: score})
		}, func(i int, normalized []float32, length float32) {
			// The stored node is read for these: only when the copy cannot rule it out.
			bound := e.copyBound(normalized, length)
			found[i].score = math.Min(found[i].score, float64(atLeast32(bound)))
			found[i].scored = !e.spec.reaches(bound)
		}); err != nil {
			return err
		}
		for _, node := range found {
			if !node.scored {
				heap.Push(&e.nodes, node.exactHit)
			}
		}
	}
	return nil
}

// hitScore is the score by which one of vectors makes its node a hit: the best that
// is finite, -Inf when there is none.
func (q cypherVectorQuery) hitScore(vectors ...[]float32) float64 {
	best := math.Inf(-1)
	for _, vec := range vectors {
		if score := q.score(vec); score > best && !math.IsInf(score, 1) {
			best = score
		}
	}
	return best
}

// isHit reports whether a node with this score is a hit of the query.
func (e *exactSearch[at]) isHit(score float64) bool {
	return !math.IsInf(score, -1) && e.spec.reaches(score)
}

// keep takes a hit that waits for its turn. Only so many of them wait with their
// images as the page has hits, and none when every node is scored (whole): which ones
// had an image would then be chance, and with it the number of reads. The others are
// read again when they are needed.
func (e *exactSearch[at]) keep(hit exactHit) {
	if e.isHit(hit.score) {
		if e.admits == nil && !e.returns || e.whole != nil || e.images >= min(e.spec.Limit, exactBlock) {
			hit.image = nil
		}
		if hit.image != nil {
			e.images++
		}
		if e.ordered {
			heap.Push(&e.known, hit)
		} else {
			e.known = append(e.known, hit)
		}
	}
}

// scoreNode scores a node once, as a whole, by its stored values.
func (e *exactSearch[at]) scoreNode(ctx context.Context, id string) error {
	if _, done := e.read[id]; done {
		return nil
	}
	hit, err := e.readNode(ctx, id)
	if err != nil {
		return err
	}
	e.keep(hit)
	return nil
}

// readNode reads a node and returns it as a hit with its score.
func (e *exactSearch[at]) readNode(ctx context.Context, id string) (exactHit, error) {
	for {
		if err := ctx.Err(); err != nil {
			return exactHit{}, err
		}
		if e.read == nil {
			e.read = make(map[string]int)
		}
		e.read[id]++
		changes := e.changed.count(id)
		node, score, learned, err := e.service.exactStoredNodeScore(ctx, &e.counter, id, e.prepared, e.spec, e.vectorName)
		e.learned = e.learned || learned
		if err != nil {
			return exactHit{}, err
		}
		if e.changed.count(id) == changes { // the index named the sources in one state
			return exactHit{id: id, score: score, again: true, whole: true, version: e.read[id], image: node}, nil
		}
	}
}

// representsNodeLocked reports whether the vector with this key represents node id
// for a query, how many vectors do, and whether there are others that do when none
// of these has a score. Caller holds indexMu and mu.
func (s *Service) representsNodeLocked(id, key string, spec VectorQuerySpec, vectorName string) (vectors int, others, represents bool) {
	if spec.Label != "" && !slices.Contains(s.nodeLabels[id], spec.Label) {
		return 0, false, false
	}
	sources := representingVectors(spec.Property, vectorName, s.nodeNamedVector[id], s.nodePropVector[id], s.nodeChunkVectors[id])
	if len(sources) == 0 {
		return 0, false, false
	}
	return len(sources[0]), len(sources) > 1, slices.Contains(sources[0], key)
}

// representingVectors is the one answer to which of a node's vector entries
// represent it for a query. It returns the entries of each source that has some, in
// the order of VectorSourcePrecedence: the first ones represent the node, and the
// next only when none of those can be read or has a score. A vector without a
// direction has no score on Neo4j's cosine scale, but 0 on the raw scale that
// Qdrant's searches use (VectorScoreSimilarity), and stays a hit there.
func representingVectors(property, vectorName string, named, properties map[string]string, chunks []string) [][]string {
	sources := make([][]string, 0, 1)
	for _, source := range VectorSourcePrecedence(property) {
		var keys []string
		switch source {
		case VectorSourceNamed:
			if key, ok := named[vectorName]; ok {
				keys = []string{key}
			}
		case VectorSourceAnyNamed:
			for _, key := range named {
				keys = append(keys, key)
			}
		case VectorSourceProperty:
			if key, ok := properties[property]; ok {
				keys = []string{key}
			}
		case VectorSourceChunks:
			keys = chunks
		}
		if len(keys) > 0 {
			sources = append(sources, keys)
		}
	}
	return sources
}

// exactStoredNodeScore scores node id by the numbers of the stored node, as the index
// scores them (scoredVector), and returns that node. The score is -Inf for a node that
// is gone, hidden, or has no vector that the query and the client can read.
//
// The node is read before the index is asked: for a client with limited rights, a
// vector hidden from it must not decide what its search reads.
func (s *Service) exactStoredNodeScore(ctx context.Context, counter **queryprofile.ReadCounter, id string, prepared cypherVectorQuery, spec VectorQuerySpec, vectorName string) (node *storage.Node, score float64, learned bool, err error) {
	if *counter == nil {
		*counter = queryprofile.Access(ctx, queryprofile.KindNodeByIDSeek, "")
	}
	node, err = ReadHit(ctx, storage.NodeID(id), s.searchReadEngine(ctx).GetNode)
	queryprofile.EntityReadResult(*counter, node, err)
	if err != nil {
		return nil, 0, false, err
	}
	if node == nil {
		return nil, math.Inf(-1), false, nil
	}
	learned = s.learnRowLengths(node)
	sources, err := s.queryVectorsOf(ctx, node, spec, vectorName, len(prepared.query))
	for _, entries := range sources {
		vectors := make([][]float32, len(entries))
		for i, entry := range entries {
			vectors[i] = scoredVector(entry.vector)
		}
		if score := prepared.hitScore(vectors...); !math.IsInf(score, -1) {
			return node, score, learned, nil
		}
	}
	return node, math.Inf(-1), learned, err
}

// queryVectorsOf returns the vectors that a stored node has for a query, source by
// source (storedVectorSources); none when it has not the label, or is no node to
// index. The node alone decides which vectors count and in which order, whatever the
// index holds of it: that can be an earlier state.
func (s *Service) queryVectorsOf(ctx context.Context, node *storage.Node, spec VectorQuerySpec, vectorName string, dims int) ([][]nodeVectorEntry, error) {
	if spec.Label != "" && !slices.Contains(node.Labels, spec.Label) {
		return nil, nil
	}
	sources := s.storedVectorSources(node, spec.Property, vectorName, dims)
	if len(sources) == 0 {
		return nil, nil
	}
	// A node that the index holds has passed shouldIndexNode, unless it was written
	// since. In this order: a write that no longer waits is in the index.
	if refreshPending(s, &s.nodeMutations, node.ID) || !s.holdsNodeVectors(string(node.ID)) {
		if indexed, err := s.shouldIndexNode(ctx, node); err != nil || !indexed {
			return nil, err
		}
	}
	return sources, nil
}

// holdsNodeVectors reports whether the index has a vector of node id.
func (s *Service) holdsNodeVectors(id string) bool {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.nodeNamedVector[id])+len(s.nodePropVector[id])+len(s.nodeChunkVectors[id]) > 0
}

// waitsWithLabel reports whether node id, whose write waits for the index, has this
// label. The question is the search's own: the client's profile does not show it, or
// it would tell of writes elsewhere in the graph. A node that cannot be read ends the
// search only when it has the label.
func (s *Service) waitsWithLabel(ctx context.Context, id, label string) (bool, error) {
	ctx = queryprofile.WithObserver(ctx, nil)
	node, err := s.readHitNode(ctx, storage.NodeID(id))
	if err == nil || ctx.Err() != nil {
		return node != nil && slices.Contains(node.Labels, label), err
	}
	ids, lookupErr := storage.NodeIDsByLabel(ctx, s.engine, label, 0)
	if lookupErr != nil || slices.Contains(ids, storage.NodeID(id)) {
		return false, err
	}
	return false, nil
}

// changedNodes are the nodes that the index does not answer for in one search: those
// with a write that waited for the index when the search began, and those written
// since. A node is counted when its write is reserved and when it is applied.
type changedNodes struct {
	any atomic.Bool // set with the first node
	mu  sync.Mutex
	ids map[string]int
}

// count is how often node id was changed until now.
func (c *changedNodes) count(id string) int {
	if !c.any.Load() {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ids[id]
}

func (c *changedNodes) add(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ids == nil {
		c.ids = make(map[string]int)
	}
	c.ids[id]++
	c.any.Store(true)
}

// all returns the nodes changed until now.
func (c *changedNodes) all() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.ids)
}

// changeWatchers are the running searches that want to know of changed nodes.
type changeWatchers struct {
	count   atomic.Int32
	mu      sync.Mutex
	running map[*changedNodes]struct{}
}

// watchChangesLocked starts the list of one search, or continues it. The caller holds
// indexMu, so that each write is wholly before the search or in its list.
func (s *Service) watchChangesLocked(changed *changedNodes) {
	s.nodeMutationMu.Lock()
	defer s.nodeMutationMu.Unlock()
	w := &s.exactSearches
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, running := w.running[changed]; running {
		return
	}
	if w.running == nil {
		w.running = make(map[*changedNodes]struct{})
	}
	w.running[changed] = struct{}{}
	w.count.Store(int32(len(w.running)))
	for id := range s.nodeMutations.pending {
		changed.add(string(id))
	}
}

func (w *changeWatchers) remove(changed *changedNodes) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.running, changed)
	w.count.Store(int32(len(w.running)))
}

// noteChangeLocked tells the running searches that node id was written, or that its
// entries change now. The caller holds nodeMutationMu when it reserves the write,
// and indexMu for writing before it changes the entries.
func (s *Service) noteChangeLocked(id string) {
	w := &s.exactSearches
	if w.count.Load() == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for changed := range w.running {
		changed.add(id)
	}
}

// learnRowLengths gives the node's rows in the vector file their lengths when a
// version that kept none has saved them. It reports whether it gave any.
func (s *Service) learnRowLengths(node *storage.Node) (learned bool) {
	s.mu.RLock()
	rows := s.vectorFileStore
	s.mu.RUnlock()
	if rows == nil {
		return false
	}
	s.forEachNodeVectorEntry(node, rows.GetDimensions(), func(item nodeVectorEntry) bool {
		if rows.lengthUnknown(item.key) {
			learned = rows.holds(item.key, item.vector) || learned
		}
		return true
	})
	return learned
}

// exactHits answers an exact search. everyNode reads and scores every node of the
// index instead of going over its vectors: for a client that may not read the
// whole graph, because vectors hidden from it must not decide how much work its
// search does, and while the index is being built from a file.
func exactHits[at any](ctx context.Context, search exactSearch[at], everyNode bool) ([]VectorQueryHit, error) {
	if !search.prepared.valid {
		return nil, nil
	}
	for {
		attempt := search
		if everyNode {
			var err error
			if attempt.whole, err = search.service.indexedNodes(ctx, search.spec.Label, search.changed); err != nil {
				return nil, err
			}
		} else if err := attempt.sweep(ctx); err != nil {
			if errors.Is(err, errVectorsMoved) {
				continue
			}
			return nil, err
		}
		if err := exactStep(ctx, "selection"); err != nil {
			return nil, err
		}
		hits, err := attempt.hits(ctx)
		if attempt.learned {
			search.service.schedulePersist() // so that the next start has them
		}
		if !errors.Is(err, errVectorsMoved) {
			return hits, err
		}
	}
}

// indexedNodes returns the nodes of the index with this label, or all, and starts
// the list of changed ones, which has those that come or go on the way.
func (s *Service) indexedNodes(ctx context.Context, label string, changed *changedNodes) (map[string]int, error) {
	if err := exactStep(ctx, "nodes"); err != nil {
		return nil, err
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	s.watchChangesLocked(changed)
	nodes := make(map[string]int)
	step := 0
	for id, labels := range s.nodeLabels {
		if step++; step%exactBlock == 0 {
			s.indexMu.RUnlock()
			err := exactStep(ctx, "nodes")
			s.indexMu.RLock()
			if err != nil {
				return nil, err
			}
		}
		if label == "" || slices.Contains(labels, label) {
			nodes[id] = 0
		}
	}
	return nodes, nil
}

// readsEveryNodeVector proves that the client can read every node with its
// properties and embeddings, so that no vector is hidden from it.
func (scope *indexedSearchScope) readsEveryNodeVector() bool {
	if scope.keywordRestricted(false) {
		return false
	}
	request, database := scope.principal, storage.DatabaseOf(scope.service.engine)
	if database == "" {
		database = scope.service.continuationDatabase()
	}
	return request.Access.AllowsEntireGraphAction("graph.node.embedding.read", request.DatabaseID(database), request.HomeDatabaseID)
}

// memoryVectors are the vectors of the index in memory. lock and unlock are called
// around each step of a pass.
type memoryVectors struct {
	index        *VectorIndex
	dimensions   int
	lock, unlock func()
}

// memoryPlace names a vector and holds what the index scores for it. Published
// vectors are never changed, only replaced.
type memoryPlace struct {
	key    vectorEntryID
	scored *float32
}

func (m memoryVectors) sweep(ctx context.Context, _ int, visit func(memoryPlace, []float32, rowCode, float32) bool) error {
	if err := exactStep(ctx, "pass"); err != nil {
		return err
	}
	m.lock()
	defer m.unlock()
	step := 0
	// The two tables belong together. The index gets new ones when its vectors move
	// to a file meanwhile; the range keeps the first one it was given.
	raws := m.index.rawVectors
	// A write between two steps may add or remove vectors: the range goes on, and
	// may or may not see them. The nodes of all these writes are in changedNodes.
	for id, normalized := range m.index.vectors {
		if step++; step%exactBlock == 0 {
			m.unlock()
			err := exactStep(ctx, "pass")
			m.lock()
			if err != nil {
				return err
			}
		}
		if len(normalized) != m.dimensions || m.dimensions == 0 {
			continue
		}
		scored, length := normalized, float32(1)
		if len(raws) > 0 {
			if raw, ok := raws[id]; ok {
				scored, length = raw, rowLength(raw)
			}
		}
		if normalized[0] == 0 && vectorLength(normalized) == 0 {
			length = lengthOutOfRange
		}
		visit(memoryPlace{key: vectorEntryIdentity(id), scored: &scored[0]}, normalized, nil, length)
	}
	return nil
}

func (m memoryVectors) keys(keys []vectorEntryID, places []exactBound[memoryPlace]) ([]vectorEntryID, error) {
	for _, bound := range places {
		keys = append(keys, bound.place.key)
	}
	return keys, nil
}

func (m memoryVectors) score(_ context.Context, places []memoryPlace, byNode bool, score func(int, []float32), _ func(int, []float32, float32)) error {
	if byNode {
		return nil
	}
	for i, place := range places {
		score(i, unsafe.Slice(place.scored, m.dimensions))
	}
	return nil
}

// fileVectors are the vectors of the vector file. No lock is held between the
// steps of a search; a place is the number of a row.
type fileVectors struct {
	store  *VectorFileStore
	layout uint64
	coded  bool // some of the bounds come from codes
}

func (f *fileVectors) sweep(ctx context.Context, most int, visit func(uint32, []float32, rowCode, float32) bool) (err error) {
	f.layout, f.coded, err = f.store.sweepRows(ctx, most, func(row vfsCandidateOffset, normalized []float32, code rowCode) bool {
		return visit(uint32(row.ordinal), normalized, code, row.length)
	})
	return err
}

func (f *fileVectors) keys(keys []vectorEntryID, places []exactBound[uint32]) ([]vectorEntryID, error) {
	err := f.store.withLayout(f.layout, func() {
		for _, bound := range places {
			keys = append(keys, f.store.rowKeys[bound.place])
		}
	})
	return keys, err
}

// score reads the rows. One of length 1 stands for its vector.
func (f *fileVectors) score(ctx context.Context, places []uint32, byNode bool, score func(int, []float32), sharpen func(int, []float32, float32)) error {
	stands := func(length float32) bool { return length == 1 && !byNode }
	return f.store.visitPlaces(ctx, f.layout, places, func(length float32) bool { return f.coded || stands(length) }, f.coded, func(i int, row []float32, length float32) {
		if stands(length) {
			score(i, row)
		} else {
			sharpen(i, row, length)
		}
	})
}

// rowBound is at least score(v) for every vector v of this length whose normalized
// copy has the dot product dot with the normalized query. The two are computed by
// different float32 routines, whose cosines differ by up to exactScoreSlack; the
// slack is taken twice to cover the rounding of the length and of the last steps.
// It is +Inf when the copy cannot tell.
func (q cypherVectorQuery) rowBound(dot float64, length float32) float64 {
	if math.IsNaN(dot) || math.IsInf(dot, 0) || length < 0 || length == 0 && (dot == 0 || q.lengthMatters()) {
		return math.Inf(1)
	}
	slack := 2 * exactScoreSlack(len(q.query))
	if !q.lengthMatters() {
		if q.scale == VectorScoreSimilarity {
			return dot + slack
		}
		return math.Max((1+dot+slack)/2, 0)
	}
	product, squares := q.length*float64(length), q.length*q.length+float64(length)*float64(length)
	if q.similarity == "dot" {
		return product * (dot + slack)
	}
	distance := math.Max(squares-2*product*(dot+slack), 0) * (1 - slack) // squared
	if q.scale == VectorScoreSimilarity {
		return (1 + slack) / (1 + math.Sqrt(distance))
	}
	return (1 + slack) / (1 + distance)
}

// lengthMatters reports whether a score depends on the length of the vectors, not
// only on their direction.
func (q cypherVectorQuery) lengthMatters() bool {
	return q.similarity == "euclidean" || q.similarity == "dot"
}
