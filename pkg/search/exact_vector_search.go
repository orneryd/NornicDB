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
	"time"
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
//     product with its normalized copy. It keeps the vectors that can reach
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
//     the filter and the node that is returned (SearchOptions.HitImage, HitPayload). A
//     search with one of them takes each hit it gives out from such a read,
//     so it needs no notice of a write for that.
//
// So a write that was committed before the search is in its answer; of a later one
// the answer has the state before or after, and a node that is a hit in both is
// never missing.

// exactVectors are the vectors an exact search goes over. at is where a vector is.
type exactVectors[at any] interface {
	// sweep calls visit with each vector's normalized copy, which is borrowed until
	// visit returns, and its length (vectorRowLengths). The copy is nil when it
	// cannot be read.
	sweep(ctx context.Context, visit func(place at, normalized []float32, length float32)) error
	// keys appends the entry keys of the vectors at places of the last sweep.
	keys(keys []vectorEntryID, places []exactBound[at]) ([]vectorEntryID, error)
	// score calls score with the vector at each place that the index can score
	// without the stored node.
	score(ctx context.Context, places []at, score func(i int, vec []float32)) error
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
	// admits is the filter. returns is set when the hits are to have their nodes, and
	// returnsVectors when these are to have their vectors.
	admits                  func(node *storage.Node) (bool, error)
	returns, returnsVectors bool

	// bounds are the vectors not looked at yet. nodes are the nodes that only their
	// stored values can score, a heap with the bound as the score.
	bounds boundHeap[at]
	nodes  hitHeap
	// whole are the nodes to be scored as a whole from the start. false is for one
	// that is read like the others, but whose score is not used (candidates).
	whole map[string]bool
	// known are the hits found and not given out yet, a heap once ordered is set.
	known   hitHeap
	ordered bool
	read    map[string]int // nodes scored as a whole, with the number of the read
	changed *changedNodes
	images  int  // how many of known have an image
	learned bool // a length that the saved file lacks
	counter *queryprofile.ReadCounter
}

// sweep makes the pass.
func (e *exactSearch[at]) sweep(ctx context.Context) error {
	query := vector.Normalize(e.prepared.query)
	usable := normalizesInFloat32(e.prepared.length)
	slack := 2 * exactScoreSlack(len(query))
	return e.vectors.sweep(ctx, func(place at, normalized []float32, length float32) {
		bound := math.Inf(1)
		// Without a length only the copy itself can tell whether it has the
		// direction of its vector: it has length 1 then.
		if usable && normalized != nil && (length != 0 || math.Abs(float64(vector.DotProductSIMD(normalized, normalized))-1) <= slack) {
			bound = e.prepared.rowBound(float64(vector.DotProductSIMD(query, normalized)), length)
		}
		if e.spec.reaches(bound) {
			e.bounds = append(e.bounds, exactBound[at]{place: place, bound: atLeast32(bound)})
		}
	})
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
	for id, counts := range e.whole {
		hit, err := e.readNode(ctx, id)
		if err != nil {
			// The build went on without this node, and so does the search.
			if ctx.Err() == nil && e.changed.count(id) == 0 && e.service.buildSkipped(id) {
				continue
			}
			return nil, err
		}
		if counts || e.changed.count(id) != 0 {
			e.keep(hit)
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
			if hit.Node = next.image; !e.returnsVectors {
				hit.Node = withoutVectors(next.image)
			}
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
		if !e.byNode {
			err := e.vectors.score(ctx, places, func(i int, vec []float32) {
				score := e.prepared.hitScore(vec)
				if found[i].others && math.IsInf(score, -1) {
					return // the whole node tells
				}
				found[i].scored = true
				e.keep(exactHit{id: found[i].id, again: found[i].again, score: score})
			})
			if err != nil {
				return err
			}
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

// withoutVectors is node without the vectors that it holds beside its properties.
func withoutVectors(node *storage.Node) *storage.Node {
	image := *node
	image.NamedEmbeddings, image.ChunkEmbeddings = nil, nil
	return &image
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
// index holds of it: that can be an earlier state. Of a version under a temporal constraint
// the index knows whether it counts: it judges it when it is written or built, and not when
// its time ends or begins. The node is read by then, so asking tells nothing of a hidden
// vector.
func (s *Service) queryVectorsOf(ctx context.Context, node *storage.Node, spec VectorQuerySpec, vectorName string, dims int) ([][]nodeVectorEntry, error) {
	if spec.Label != "" && !slices.Contains(node.Labels, spec.Label) {
		return nil, nil
	}
	sources := s.storedVectorSources(node, spec.Property, vectorName, dims)
	if len(sources) == 0 {
		return nil, nil
	}
	// In this order: a write that no longer waits is in the index.
	waits := refreshPending(s, &s.nodeMutations, node.ID)
	if !waits && s.holdsOneOf(string(node.ID), sources) {
		return sources, nil
	}
	constraints := s.temporalConstraints(ctx)
	if len(constraints) > 0 {
		// The client may not see the times of the node, so node can lack them.
		stored, err := ReadHit(queryprofile.WithObserver(ctx, nil), node.ID, s.timesReader(constraints))
		if err != nil || stored == nil || !waits && isVersion(stored, constraints) {
			return nil, err
		}
		node = stored
	}
	if waits {
		if indexed, err := s.shouldIndexNode(ctx, node); err != nil || !indexed {
			return nil, err
		}
	}
	return sources, nil
}

// holdsOneOf reports whether the index has one of these vectors of node id. It is not asked
// for others: the client may not know that there are some.
func (s *Service) holdsOneOf(id string, sources [][]nodeVectorEntry) bool {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	for _, entries := range sources {
		for _, item := range entries {
			var held bool
			switch item.entry.Kind {
			case vectorEntryNamed:
				_, held = s.nodeNamedVector[id][item.entry.Name]
			case vectorEntryProperty:
				_, held = s.nodePropVector[id][item.entry.Name]
			default:
				held = slices.Contains(s.nodeChunkVectors[id], item.key)
			}
			if held {
				return true
			}
		}
	}
	return false
}

// holdsNodeVectorsLocked reports whether the index has a vector of node id. Caller holds
// indexMu.
func (s *Service) holdsNodeVectorsLocked(id string) bool {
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
// index instead of going over its vectors, while the index is being built from a
// file. hidden is for a client that may not read the whole graph: vectors hidden
// from it must not decide how much work its search does, so that it reads every
// stored node with the label.
func exactHits[at any](ctx context.Context, search exactSearch[at], everyNode, hidden bool) ([]VectorQueryHit, error) {
	if !search.prepared.valid {
		return nil, nil
	}
	for {
		attempt := search
		if everyNode || hidden {
			var err error
			if attempt.whole, err = search.service.candidates(ctx, search.spec.Label, hidden, search.changed); err != nil {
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

// candidates returns the nodes that an exact search reads one by one: the stored nodes
// with this label, or all, but no closed version (closedAmong). It is the one list for every
// client, and it starts the list of changed nodes, which has those that come or go on the
// way. true is for a node whose vectors count, because the index has what is stored of it
// (vectorsCountLocked). Whether the index has a version is asked after its read
// (queryVectorsOf).
//
// Only a client from which vectors are hidden also reads nodes that do not count (false):
// whatever the index has or lacks of a node must not show in its reads. The questions of
// the list are the search's own and not in the client's profile (waitsWithLabel).
//
// The IDs come without the bodies. A node that cannot be read is met by the search, which
// passes over it if the build did (buildSkipped).
func (s *Service) candidates(ctx context.Context, label string, hidden bool, changed *changedNodes) (map[string]bool, error) {
	if err := exactStep(ctx, "nodes"); err != nil {
		return nil, err
	}
	s.indexMu.RLock()
	s.watchChangesLocked(changed)
	s.indexMu.RUnlock()
	ctx = queryprofile.WithObserver(ctx, nil)
	var ids []storage.NodeID
	var err error
	if label != "" {
		ids, err = storage.NodeIDsByLabel(ctx, s.engine, label, 0)
	} else { // only a program that uses this package itself asks without one
		ids, err = storage.NodeIDs(ctx, s.engine)
	}
	if err != nil {
		return nil, HitReadError(ctx, err)
	}
	closed, err := s.closedAmong(ctx, label, ids)
	if err != nil {
		return nil, err
	}
	nodes := make(map[string]bool, len(ids))
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	hasAll := s.leftOut.none()
	for i, nodeID := range ids {
		if (i+1)%exactBlock == 0 { // what is written meanwhile is among the changed ones
			s.indexMu.RUnlock()
			err := exactStep(ctx, "nodes")
			s.indexMu.RLock()
			if err != nil {
				return nil, err
			}
		}
		if _, isClosed := closed[nodeID]; isClosed {
			continue
		}
		id := string(nodeID)
		if counts := hasAll || s.vectorsCountLocked(id); counts || hidden {
			nodes[id] = counts
		}
	}
	return nodes, nil
}

// closedAmong returns those of the nodes that are closed versions under a temporal
// constraint: their time had ended when they were last written. The index never has one of
// them, so that a long history need not be read. The stored times alone tell it, and
// nothing of a hidden vector. A time of writing that is still to come is taken for now. A
// node is asked about once, without its other properties and its vectors, and only if it
// can have the label of a constraint (labeledAmong).
//
// label is what all of the nodes have, if it is not empty.
func (s *Service) closedAmong(ctx context.Context, label string, ids []storage.NodeID) (map[storage.NodeID]struct{}, error) {
	constraints := s.temporalConstraints(ctx)
	if len(constraints) == 0 {
		return nil, nil
	}
	ids, err := s.labeledAmong(ctx, label, ids, constraints)
	if err != nil {
		return nil, err
	}
	read, now := s.timesReader(constraints), time.Now()
	closed := make(map[storage.NodeID]struct{})
	for _, id := range ids {
		node, err := read(ctx, id)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil || node == nil {
			continue // the search meets it itself
		}
		written := node.UpdatedAt
		if written.After(now) {
			written = now
		}
		for _, constraint := range constraints {
			if _, end, ends, about := storage.TemporalWindow(node, constraint); about && ends && !end.After(written) {
				closed[id] = struct{}{}
			}
		}
	}
	return closed, nil
}

// temporalConstraints returns the temporal constraints of nodes, if the engine judges
// versions by them (shouldIndexNode). The question is the search's own.
func (s *Service) temporalConstraints(ctx context.Context) []storage.Constraint {
	if _, judges := s.engine.(storage.TemporalCurrentNodeEngine); !judges {
		return nil
	}
	var temporal []storage.Constraint
	for _, constraint := range s.schemaConstraints(queryprofile.WithObserver(ctx, nil)) {
		if constraint.Type == storage.ConstraintTemporal && constraint.EffectiveEntityType() == storage.ConstraintEntityNode {
			temporal = append(temporal, constraint)
		}
	}
	return temporal
}

// timesReader reads a stored node with the properties of these constraints alone.
func (s *Service) timesReader(constraints []storage.Constraint) func(context.Context, storage.NodeID) (*storage.Node, error) {
	projected, ok := s.engine.(storage.ProjectedNodeReader)
	if !ok {
		return s.engine.GetNode
	}
	var properties []string
	for _, constraint := range constraints {
		properties = append(properties, constraint.Properties...)
	}
	return func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
		return projected.GetNodeProjected(ctx, id, properties)
	}
}

// isVersion reports whether one of the constraints is about this stored node.
func isVersion(stored *storage.Node, constraints []storage.Constraint) bool {
	return slices.ContainsFunc(constraints, func(constraint storage.Constraint) bool {
		_, _, _, about := storage.TemporalWindow(stored, constraint)
		return about
	})
}

// labeledAmong returns those of the nodes that can have the label of one of the
// constraints. It looks at no more nodes with such a label than there are candidates: if
// there are more, all of the candidates are returned.
func (s *Service) labeledAmong(ctx context.Context, label string, ids []storage.NodeID, constraints []storage.Constraint) ([]storage.NodeID, error) {
	if len(ids) == 0 || slices.ContainsFunc(constraints, func(c storage.Constraint) bool { return c.Label == label }) {
		return ids, nil
	}
	labeled := make(map[storage.NodeID]struct{})
	asked := make(map[string]struct{})
	for _, constraint := range constraints {
		if _, again := asked[constraint.Label]; again {
			continue
		}
		asked[constraint.Label] = struct{}{}
		some, err := storage.NodeIDsByLabel(ctx, s.engine, constraint.Label, len(ids))
		if err != nil {
			return nil, HitReadError(ctx, err)
		}
		if len(some) == len(ids) {
			return ids, nil
		}
		for _, id := range some {
			labeled[id] = struct{}{}
		}
	}
	var among []storage.NodeID
	for _, id := range ids {
		if _, can := labeled[id]; can {
			among = append(among, id)
		}
	}
	return among, nil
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

func (m memoryVectors) sweep(ctx context.Context, visit func(memoryPlace, []float32, float32)) error {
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
		visit(memoryPlace{key: vectorEntryIdentity(id), scored: &scored[0]}, normalized, length)
	}
	return nil
}

func (m memoryVectors) keys(keys []vectorEntryID, places []exactBound[memoryPlace]) ([]vectorEntryID, error) {
	for _, bound := range places {
		keys = append(keys, bound.place.key)
	}
	return keys, nil
}

func (m memoryVectors) score(_ context.Context, places []memoryPlace, score func(int, []float32)) error {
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
}

func (f *fileVectors) sweep(ctx context.Context, visit func(uint32, []float32, float32)) (err error) {
	f.layout, err = f.store.sweepRows(ctx, func(row vfsCandidateOffset, normalized []float32) {
		visit(uint32(row.ordinal), normalized, row.length)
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

func (f *fileVectors) score(ctx context.Context, places []uint32, score func(int, []float32)) error {
	return f.store.visitUnitRows(ctx, f.layout, places, score)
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
