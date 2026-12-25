package search

import (
	"container/heap"
	"context"
	"errors"
	gomath "math"
	"slices"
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

// exactVectors are the vectors an exact search goes over. at is where a vector is.
type exactVectors[at any] interface {
	// sweep calls visit with each vector's normalized copy, which is borrowed until
	// visit returns, and its length (vectorRowLengths). At the end it calls done
	// with the state that the pass has seen: live, when set, tells the vectors
	// that were replaced or removed on the way, and waiting has the nodes with a
	// write that is not, or not wholly, in the index.
	sweep(ctx context.Context, needLength bool, visit func(place at, normalized []float32, length float32), done func(live func(at) bool, waiting map[string]struct{})) error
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
// that a COMMIT needs are held for one step at a time over the vector file.
const exactBlock = 1024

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
}

// before is the order of the hits: the higher score first, and among equal
// scores the lower ID. A score that is not a number comes last.
func (h exactHit) before(other exactHit) bool {
	if mine, others := math.IsNaN(h.score), math.IsNaN(other.score); mine || others {
		return others && (!mine || h.id < other.id)
	}
	return h.score > other.score || h.score == other.score && h.id < other.id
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
	admits func(id string) (bool, error)

	// bounds are the vectors not looked at yet. nodes are the nodes that only their
	// stored values can score, a heap with the bound as the score.
	bounds  boundHeap[at]
	nodes   hitHeap
	waiting map[string]struct{}
	// known are the hits found and not given out yet, a heap once ordered is set.
	known   hitHeap
	ordered bool
	read    map[string]struct{} // nodes scored as a whole
	counter *queryprofile.ReadCounter
}

// sweep makes the pass.
func (e *exactSearch[at]) sweep(ctx context.Context) error {
	query := vector.Normalize(e.prepared.query)
	usable := normalizesInFloat32(e.prepared.length)
	return e.vectors.sweep(ctx, e.prepared.lengthMatters(), func(place at, normalized []float32, length float32) {
		bound := math.Inf(1)
		if usable {
			bound = e.prepared.rowBound(float64(vector.DotProductSIMD(query, normalized)), length)
		}
		if e.spec.reaches(bound) {
			e.bounds = append(e.bounds, exactBound[at]{place: place, bound: atLeast32(bound)})
		}
	}, func(live func(at) bool, waiting map[string]struct{}) {
		e.waiting = waiting
		if live != nil {
			e.bounds = slices.DeleteFunc(e.bounds, func(b exactBound[at]) bool { return !live(b.place) })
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

// hits makes the selection after a sweep.
func (e *exactSearch[at]) hits(ctx context.Context) ([]VectorQueryHit, error) {
	for id := range e.waiting {
		if err := e.scoreNode(ctx, id); err != nil {
			return nil, err
		}
	}
	var hits []VectorQueryHit
	var emitted map[string]struct{}
	heaped, sorted := false, false
	for len(hits) < e.spec.Limit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if all := len(e.bounds)+len(e.nodes) == 0; all && !sorted {
			// Nothing is added any more: a sorted list gives out many hits faster.
			slices.SortFunc(e.known, func(a, b exactHit) int {
				switch {
				case a.before(b):
					return -1
				case b.before(a):
					return 1
				}
				return 0
			})
			sorted = true
		} else if !all && !e.ordered {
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
			needed := max(e.spec.Limit-len(hits), 64)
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
		if next.again {
			if _, done := emitted[next.id]; done {
				continue
			}
			if emitted == nil {
				emitted = make(map[string]struct{})
			}
			emitted[next.id] = struct{}{}
		}
		if e.admits != nil {
			if ok, err := e.admits(next.id); err != nil {
				return nil, err
			} else if !ok {
				continue
			}
		}
		hits = append(hits, VectorQueryHit{ID: next.id, Score: next.score})
	}
	return hits, nil
}

// resolve looks up the nodes that the vectors represent for the query, and scores
// those that the index can score.
func (e *exactSearch[at]) resolve(ctx context.Context, bounds []exactBound[at]) error {
	type candidate struct {
		exactHit
		scored bool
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
		s.indexMu.RLock()
		s.mu.RLock()
		for i, entry := range keys {
			key := entry.entryKeyString()
			id, ok := vectorEntryOwner(key)
			if !ok {
				continue
			}
			if _, waits := e.waiting[id]; waits {
				continue
			}
			if vectors, represents := s.representsNodeLocked(id, key, e.spec, e.vectorName); represents {
				places = append(places, block[i].place)
				found = append(found, candidate{exactHit: exactHit{id: id, score: float64(block[i].bound), again: vectors > 1}})
			}
		}
		s.mu.RUnlock()
		s.indexMu.RUnlock()
		if !e.byNode {
			err := e.vectors.score(ctx, places, func(i int, vec []float32) {
				found[i].scored = true
				e.keep(exactHit{id: found[i].id, again: found[i].again, score: e.prepared.score(vec)})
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

func (e *exactSearch[at]) keep(hit exactHit) {
	if !math.IsInf(hit.score, -1) && e.spec.reaches(hit.score) {
		if e.ordered {
			heap.Push(&e.known, hit)
		} else {
			e.known = append(e.known, hit)
		}
	}
}

// scoreNode scores a node once, as a whole, by its stored values.
func (e *exactSearch[at]) scoreNode(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, done := e.read[id]; done {
		return nil
	}
	if e.read == nil {
		e.read = make(map[string]struct{})
	}
	e.read[id] = struct{}{}
	score, err := e.service.exactStoredNodeScore(ctx, &e.counter, id, e.prepared, e.spec, e.vectorName)
	if err != nil {
		return err
	}
	e.keep(exactHit{id: id, score: score, again: true})
	return nil
}

// representsNodeLocked reports whether the vector with this key represents node id
// for a query, and how many vectors do. Caller holds indexMu and mu.
func (s *Service) representsNodeLocked(id, key string, spec VectorQuerySpec, vectorName string) (vectors int, represents bool) {
	if spec.Label != "" && !slices.Contains(s.nodeLabels[id], spec.Label) {
		return 0, false
	}
	sources := representingVectors(spec.Property, vectorName, s.nodeNamedVector[id], s.nodePropVector[id], s.nodeChunkVectors[id])
	if len(sources) == 0 {
		return 0, false
	}
	return len(sources[0]), slices.Contains(sources[0], key)
}

// representingVectors is the one answer to which of a node's vector entries
// represent it for a query. It returns the entries of each source that has some, in
// the order of VectorSourcePrecedence: the first ones represent the node, and the
// next only for a reader that cannot read any of those.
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

// exactStoredNodeScore scores the stored node id by its own values, as the index
// scores them (scoredVector). It is -Inf for a node that is gone, hidden, or has no
// vector the query reads.
func (s *Service) exactStoredNodeScore(ctx context.Context, counter **queryprofile.ReadCounter, id string, prepared cypherVectorQuery, spec VectorQuerySpec, vectorName string) (float64, error) {
	// The admitted source fields, not just labels: excluded managed chunks still
	// have text and labels but must never re-enter exact search via storage.
	admitted := s.snapshotVectorQueryCandidateMeta(map[string]struct{}{id: {}})[id]
	if spec.Label != "" && !slices.Contains(admitted.labels, spec.Label) || len(admitted.named)+len(admitted.props)+len(admitted.chunks) == 0 {
		return math.Inf(-1), nil
	}
	if *counter == nil {
		*counter = queryprofile.Access(ctx, queryprofile.KindNodeByIDSeek, "")
	}
	node, err := ReadHit(ctx, storage.NodeID(id), s.searchReadEngine(ctx).GetNode)
	queryprofile.EntityReadResult(*counter, node, err)
	if err != nil {
		return 0, err
	}
	if node == nil {
		return math.Inf(-1), nil
	}
	// Restrict the durable node to the identities admitted at indexing time.
	eligible := *node
	eligible.NamedEmbeddings = make(map[string][]float32, len(admitted.named))
	for name := range admitted.named {
		eligible.NamedEmbeddings[name] = node.NamedEmbeddings[name]
	}
	eligible.Properties = make(map[string]any, len(admitted.props))
	for name := range admitted.props {
		eligible.Properties[name] = node.Properties[name]
	}
	eligible.ChunkEmbeddings = nil
	for _, chunkID := range admitted.chunks {
		chunk, ok := vectorEntryChunkIndex(id, chunkID)
		if !ok {
			continue
		}
		if chunk >= 0 && chunk < len(node.ChunkEmbeddings) {
			eligible.ChunkEmbeddings = append(eligible.ChunkEmbeddings, node.ChunkEmbeddings[chunk])
		}
	}
	s.learnRowLengths(node)
	best := math.Inf(-1)
	for _, value := range resolveCypherCandidateEmbeddings(&eligible, spec.Property, vectorName) {
		best = math.Max(best, prepared.score(scoredVector(value)))
	}
	return best, nil
}

// learnRowLengths gives the node's rows in the vector file their lengths when a
// version that kept none has saved them, and has them saved.
func (s *Service) learnRowLengths(node *storage.Node) {
	s.mu.RLock()
	rows := s.vectorFileStore
	s.mu.RUnlock()
	if rows == nil {
		return
	}
	learned := false
	s.forEachNodeVectorEntry(node, rows.GetDimensions(), func(item nodeVectorEntry) bool {
		if rows.lengthUnknown(item.key) {
			learned = rows.holds(item.key, item.vector) || learned
		}
		return true
	})
	if learned {
		s.scheduleLengthSave()
	}
}

// exactHits answers an exact search. everyNode reads and scores every node of the
// index instead of going over its vectors: for a client that may not read the
// whole graph, because vectors hidden from it must not decide how much work its
// search does, and while the index is being built from a file.
func exactHits[at any](ctx context.Context, search exactSearch[at], everyNode bool, sweep func(func(context.Context) error) error) ([]VectorQueryHit, error) {
	if !search.prepared.valid {
		return nil, nil
	}
	for {
		attempt := search
		if everyNode {
			attempt.waiting = search.service.indexedNodes()
		} else if err := sweep(attempt.sweep); err != nil {
			if errors.Is(err, errVectorsMoved) {
				continue
			}
			return nil, err
		}
		hits, err := attempt.hits(ctx)
		if !errors.Is(err, errVectorsMoved) {
			return hits, err
		}
	}
}

func (s *Service) indexedNodes() map[string]struct{} {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	nodes := make(map[string]struct{}, len(s.nodeLabels))
	for id := range s.nodeLabels {
		nodes[id] = struct{}{}
	}
	return nodes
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

// memoryVectors are the vectors of the index in memory. The caller of sweep holds
// indexMu and mu, so that the pass sees one state of the index.
type memoryVectors struct {
	index      *VectorIndex
	dimensions int
}

// memoryPlace names a vector and holds what the index scores for it. Published
// vectors are never changed, only replaced.
type memoryPlace struct {
	key    vectorEntryID
	scored *float32
}

func (m memoryVectors) sweep(ctx context.Context, needLength bool, visit func(memoryPlace, []float32, float32), done func(func(memoryPlace) bool, map[string]struct{})) error {
	work := newSearchBatch(ctx)
	m.index.mu.RLock()
	defer m.index.mu.RUnlock()
	for id, normalized := range m.index.vectors {
		if work.boundary() {
			if err := work.check(); err != nil {
				return err
			}
		}
		if len(normalized) != m.dimensions || m.dimensions == 0 {
			continue
		}
		scored, length := normalized, float32(1)
		if len(m.index.rawVectors) > 0 {
			if raw, ok := m.index.rawVectors[id]; ok {
				scored = raw
				if needLength {
					length = rowLength(raw)
				}
			}
		}
		if normalized[0] == 0 && vectorLength(normalized) == 0 {
			length = 0
		}
		visit(memoryPlace{key: vectorEntryIdentity(id), scored: &scored[0]}, normalized, length)
	}
	done(nil, nil)
	return work.check()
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
	service *Service
	store   *VectorFileStore
	layout  uint64
}

func (f *fileVectors) sweep(ctx context.Context, _ bool, visit func(uint32, []float32, float32), done func(func(uint32) bool, map[string]struct{})) (err error) {
	f.layout, err = f.store.sweepRows(ctx, func(row vfsCandidateOffset, normalized []float32) {
		visit(uint32(row.ordinal), normalized, row.length)
	}, func(live func(ordinal int64) bool) {
		// Under the file's lock: the rows of a node that is not waiting now
		// belong to one version of it.
		done(func(place uint32) bool { return live(int64(place)) }, f.service.nodesAwaitingIndex())
	})
	return err
}

func (f *fileVectors) keys(keys []vectorEntryID, places []exactBound[uint32]) ([]vectorEntryID, error) {
	return keys, f.store.withLayout(f.layout, func() {
		for _, bound := range places {
			keys = append(keys, f.store.rowKeys[bound.place])
		}
	})
}

func (f *fileVectors) score(ctx context.Context, places []uint32, score func(int, []float32)) error {
	return f.store.visitUnitRows(ctx, f.layout, places, score)
}

// nodesAwaitingIndex returns the nodes with a write whose index entries are not
// applied yet, or not all of them.
func (s *Service) nodesAwaitingIndex() map[string]struct{} {
	s.nodeMutationMu.Lock()
	defer s.nodeMutationMu.Unlock()
	if len(s.nodeMutations.pending) == 0 {
		return nil
	}
	waiting := make(map[string]struct{}, len(s.nodeMutations.pending))
	for id := range s.nodeMutations.pending {
		waiting[string(id)] = struct{}{}
	}
	return waiting
}

// rowBound is at least score(v) for every vector v of this length whose normalized
// copy has the dot product dot with the normalized query. The two are computed by
// different float32 routines, whose cosines differ by up to exactScoreSlack; the
// slack is taken twice to cover the rounding of the length and of the last steps.
// It is +Inf when the copy cannot tell.
func (q cypherVectorQuery) rowBound(dot float64, length float32) float64 {
	if math.IsNaN(dot) || math.IsInf(dot, 0) || length == 0 && (dot == 0 || q.lengthMatters()) {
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
