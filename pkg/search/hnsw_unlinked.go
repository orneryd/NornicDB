package search

import (
	"context"
	"errors"
	"slices"
)

// errHNSWUnlinked reports a graph that cannot be saved: it lacks the links of
// a vector, and a graph read from a file does not know which.
var errHNSWUnlinked = errors.New("search: HNSW graph has vectors without links")

// Adding a vector to a graph has a short and a long part. Placing it
// (placeLocked) appends to a few arrays. Linking it (linkLocked) searches the
// graph for its neighbours and takes milliseconds.
//
// A write to the serving graph does the two apart. It places all vectors of
// its node while it holds the service's locks, so a search finds the node's
// old vectors or its new ones, never a mix. It links them after it let go of
// those locks, one at a time (link). In between a vector is unlinked: the
// graph does not lead to it, so every search scores it (addUnlinkedLocked).
// A search therefore finds a node before, while and after its vectors are
// linked. Whenever it needs the graph it waits for one vector, not for all of
// the node's.
//
// An unlinked vector that is replaced or removed leaves unlinked with its
// place (removeLocked), so linking it later does nothing: it cannot bring
// back an older state of its node.

// placeUnlinked adds a vector without its links and returns its internal ID
// for link, or false when there is nothing to link.
func (h *HNSWIndex) placeUnlinked(id string, vec []float32, prepared *preparedVector) (uint32, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	internalID, normalized, err := h.placeLocked(id, vec, prepared)
	if err != nil || normalized == nil {
		return 0, false
	}
	if h.unlinked == nil {
		h.unlinked = make(map[uint32]struct{})
	}
	h.unlinked[internalID] = struct{}{}
	return internalID, true
}

// link gives an unlinked vector its links. It holds the graph for this one
// vector. The graph's locks are fair to both sides: whoever waits for the
// graph gets it before many more vectors are linked, and constant searches or
// writes cannot keep a link waiting for good.
func (h *HNSWIndex) link(internalID uint32) {
	h.walks.Lock()
	defer h.walks.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, waits := h.unlinked[internalID]; !waits {
		return // removed, replaced or linked meanwhile
	}
	vec := h.vectorAtLocked(internalID)
	if vec == nil {
		return // Its coordinates do not resolve now; searches keep scoring it.
	}
	delete(h.unlinked, internalID)
	h.linkLocked(internalID, vec, nil)
}

// unlinkedIDs lists the vectors that are unlinked now, in the order they were
// placed.
func (h *HNSWIndex) unlinkedIDs() []uint32 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.unlinked) == 0 {
		return nil
	}
	waiting := make([]uint32, 0, len(h.unlinked))
	for internalID := range h.unlinked {
		waiting = append(waiting, internalID)
	}
	slices.Sort(waiting)
	return waiting
}

// linkedSnapshot is the graph's persisted form, or nil while a vector is
// unlinked.
func (h *HNSWIndex) linkedSnapshot() *hnswIndexSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.unlinked) > 0 {
		return nil
	}
	return h.snapshotLocked()
}

// snapshotWith is the graph's persisted form for vectors in the given state. A
// vector that is unlinked is left out: the file holds the links of every vector
// it names, and a load inserts the others (loadSavedGraph).
func (h *HNSWIndex) snapshotWith(vectors vectorCheckpointGeneration) *hnswIndexSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	snap := h.snapshotLocked()
	snap.VectorState = vectors
	for internalID := range h.unlinked {
		snap.Deleted[internalID] = true
		delete(snap.IDToInternal, h.internalToID[internalID])
		snap.LiveCount--
	}
	return snap
}

// makeLinks links placed vectors of a graph, one after another. It stops when
// ctx or the service ends, or when another graph serves: nobody reads the
// other links then.
func (s *Service) makeLinks(ctx context.Context, graph *HNSWIndex, placed []uint32) {
	for _, internalID := range placed {
		s.hnswMu.RLock()
		serves := s.servingHNSW() == graph
		s.hnswMu.RUnlock()
		if !serves || ctx.Err() != nil || s.lifecycleCtx.Err() != nil {
			return
		}
		graph.link(internalID)
	}
}

// linkServingGraph makes the links the serving graph lacks now, for a save.
func (s *Service) linkServingGraph(ctx context.Context) {
	s.hnswMu.RLock()
	graph := s.servingHNSW()
	s.hnswMu.RUnlock()
	if graph != nil {
		s.makeLinks(ctx, graph, graph.unlinkedIDs())
	}
}

// addUnlinkedLocked adds the unlinked vectors to found, the result of a graph
// search of width ef, closest first. When found is full, only those that are
// not further than its last one can matter. Caller holds h.mu for reading.
func (h *HNSWIndex) addUnlinkedLocked(ctx context.Context, normalized []float32, found []hnswDistItem, ef int) ([]hnswDistItem, error) {
	scorer, _ := ctx.Value(hnswQuantizedQueryKey{}).(*hnswQuantizedQuery)
	if found == nil {
		found = h.itemsPool.Get().([]hnswDistItem)[:0]
	}
	full := len(found) > 0 && len(found) >= ef
	var furthest float32
	if full {
		furthest = found[len(found)-1].dist
	}
	scored := 0
	for internalID := range h.unlinked {
		if scored&1023 == 0 {
			if err := ctx.Err(); err != nil {
				h.itemsPool.Put(found[:0])
				return nil, err
			}
		}
		scored++
		dist, ok := h.scanDistanceLocked(normalized, internalID, scorer)
		if !ok || (full && dist > furthest) {
			continue
		}
		found = append(found, hnswDistItem{id: internalID, dist: dist})
	}
	sortDistItems(found)
	return found, nil
}
