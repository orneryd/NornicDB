package search

import "errors"

// No metadata has changed when the caller has to drain graph walks.
var errLiveGraphBusy = errors.New("live HNSW graph is serving an active walk")

// liveGraphWrite is one node write's admission to the serving graph. A
// published graph has to be searchable as soon as the write's entries are
// published: it places the node's vectors under this admission and leaves
// their links to graphWork (hnsw_unlinked.go).
type liveGraphWrite struct {
	graph    *HNSWIndex
	prepared map[string]*preparedVector // nil until prepareNodeVectors ran
	placed   []uint32
}

// graphWork is what a write still owes the graphs after its entries are
// published: changes it recorded for a graph under construction
// (hnsw_catch_up.go), and the links of the vectors it placed in the serving
// graph. Its writer does it itself (doGraphWork) once it holds none of the
// locks others wait for, and before it goes on. The writer is whoever placed
// the vectors. That is usually who stored them, but a write to a node whose
// embedding was saved a moment ago can find the new vectors before the
// embedding's own notice is delivered; then it makes their links.
type graphWork struct {
	recorded uint64
	graph    *HNSWIndex
	unlinked []uint32
}

func (work graphWork) none() bool { return work.recorded == 0 && len(work.unlinked) == 0 }

// doGraphWork does what a write owes.
func (s *Service) doGraphWork(work graphWork) {
	if work.none() {
		return
	}
	s.hnswCatchUp.pay(work.recorded)
	if len(work.unlinked) > 0 {
		s.makeLinks(s.lifecycleCtx, work.graph, work.unlinked)
		s.schedulePersist() // A graph is saved only with all its links.
	}
}

// admitLiveGraphWrite drains graph walks outside the metadata lock. The
// caller enters and leaves holding indexMu. Before changing any metadata
// it can request a non-blocking attempt. To wait it must start admission
// afresh, because another writer or rebuild may publish while unlocked.
func (s *Service) admitLiveGraphWrite(w *liveGraphWrite, wait bool) bool {
	if w.graph != nil {
		return true
	}
	for {
		s.hnswMu.RLock()
		h := s.servingHNSW()
		s.hnswMu.RUnlock()
		if h == nil || h.walks.TryLock() {
			w.graph = h
			return true
		}
		if !wait {
			return false
		}
		s.indexMu.Unlock()
		h.walks.Lock()
		s.indexMu.Lock()
		s.hnswMu.RLock()
		current := s.servingHNSW() == h
		s.hnswMu.RUnlock()
		if current {
			w.graph = h
			return true
		}
		h.walks.Unlock()
	}
}

// finishLiveGraphWrite ends the write's admission: the next walk finds all it
// published. It releases indexMu and returns the links the write owes.
func (s *Service) finishLiveGraphWrite(w *liveGraphWrite, recorded uint64) graphWork {
	s.indexMu.Unlock()
	if w.graph != nil {
		w.graph.walks.Unlock()
	}
	return graphWork{recorded: recorded, graph: w.graph, unlinked: w.placed}
}
