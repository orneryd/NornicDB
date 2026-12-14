package search

import "errors"

// No metadata has changed when the caller has to drain graph walks.
var errLiveGraphBusy = errors.New("live HNSW graph is serving an active walk")

// A published graph has to be searchable as soon as a live write returns.
// Unlike construction catch-up, these inserts borrow the writer's vectors,
// in order, through this call only. Keep the usual one-vector case inline.
type liveGraphWrite struct {
	graph        *HNSWIndex
	copiedChunks bool
	first        liveGraphInsert
	more         []liveGraphInsert
}

type liveGraphInsert struct {
	key    string
	vector []float32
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

// finishLiveGraphWrite hands off from metadata admission to the graph's
// own lock before doing the insertion work. Persistence and other graph
// readers therefore cannot pass a pending insert. New walks and later
// mutations wait outside indexMu until this writer is done.
func (s *Service) finishLiveGraphWrite(w *liveGraphWrite) {
	h := w.graph
	if h == nil {
		s.indexMu.Unlock()
		return
	}
	defer h.walks.Unlock()
	if w.first.vector == nil {
		s.indexMu.Unlock()
		return
	}
	h.mu.Lock()
	s.indexMu.Unlock()
	defer h.mu.Unlock()
	// Each key's previous entry was removed during metadata admission.
	_ = h.insertLocked(w.first.key, w.first.vector, nil)
	for _, item := range w.more {
		_ = h.insertLocked(item.key, item.vector, nil)
	}
}
