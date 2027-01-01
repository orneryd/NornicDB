package search

import (
	"context"
	"errors"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// livePopulationProof starts at the storage cut of a certified population.
// Storage records which nodes changed independently of refresh delivery. The
// service records which indexed nodes it changed, including caller-supplied
// images. A new certificate needs equality for the union of both sets.
type livePopulationProof struct {
	source       *storage.PublishedEntityChanges
	cut          storage.PublishedEntityCut
	sourcePolicy string
	settings     populationRecord
	// Changes and sequence are owned by indexMu. An oversized delta loses
	// the fast proof. Shutdown can still check a fresh, settled snapshot.
	sequence uint64
	changed  map[storage.NodeID]struct{}
	bytes    int
	overflow bool
}

const (
	livePopulationMaxNodes = 8192
	livePopulationMaxBytes = 1 << 20
)

// notePopulationNodeLocked is called by the canonical index mutation owners,
// including text-only updates and direct index mutations.
func (s *Service) notePopulationNodeLocked(id string) {
	p := s.population.live
	if p == nil || id == "" {
		return
	}
	p.sequence++
	if p.overflow {
		return
	}
	key := storage.NodeID(id)
	if _, seen := p.changed[key]; seen {
		return
	}
	const entryBytes = 40 // string header, map entry and table slack
	if len(p.changed) >= livePopulationMaxNodes || len(id)+entryBytes > livePopulationMaxBytes-p.bytes {
		p.overflow, p.changed = true, nil
		return
	}
	if p.changed == nil {
		p.changed = make(map[storage.NodeID]struct{})
	}
	p.changed[key] = struct{}{}
	p.bytes += len(id) + entryBytes
}

// retirePopulationProof is called by the population and service lifecycle
// owners with persistRunMu held.
func (s *Service) retirePopulationProof() {
	s.indexMu.Lock()
	old := s.population.live
	s.population.live = nil
	s.indexMu.Unlock()
	if old != nil {
		old.source.Close()
	}
}

type populationSaveFence struct {
	revision uint64
	proof    *livePopulationProof
	sequence uint64
}

func (s *Service) populationFence() populationSaveFence {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	fence := populationSaveFence{revision: s.IndexRevision(), proof: s.population.live}
	if fence.proof != nil {
		fence.sequence = fence.proof.sequence
	}
	return fence
}

func (s *Service) populationFenceHoldsLocked(fence populationSaveFence) bool {
	if fence.revision != s.IndexRevision() || fence.proof != s.population.live {
		return false
	}
	if fence.proof == nil {
		return true
	}
	return !fence.proof.overflow && fence.proof.sequence == fence.sequence
}

// requireNoPendingPopulationWrites reports whether the node refresh owner has
// any accepted but uninstalled work. Callers also hold indexMu so the revision
// and mutation fence are observed together.
func (s *Service) requireNoPendingPopulationWrites() bool {
	s.nodeMutationMu.Lock()
	defer s.nodeMutationMu.Unlock()
	return len(s.nodeMutations.pending) == 0 && !s.buildWrites.open.Load()
}

func (s *Service) changedPopulationNodes(view storage.PublishedEntitySnapshot, fence populationSaveFence) (map[storage.NodeID]struct{}, bool) {
	durable, complete := fence.proof.source.NodeIDsBetween(fence.proof.cut, view.PublishedCut(), livePopulationMaxNodes)
	if !complete {
		return nil, false
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	if !s.populationFenceHoldsLocked(fence) || !s.requireNoPendingPopulationWrites() {
		return nil, false
	}
	if len(durable) == 0 && len(fence.proof.changed) == 0 {
		return nil, true
	}
	ids := make(map[storage.NodeID]struct{}, min(livePopulationMaxNodes, len(durable)+len(fence.proof.changed)))
	for id := range fence.proof.changed {
		ids[id] = struct{}{}
	}
	for _, id := range durable {
		ids[id] = struct{}{}
		if len(ids) > livePopulationMaxNodes {
			return nil, false
		}
	}
	return ids, true
}

func (s *Service) verifyPopulationChanges(ctx context.Context, view storage.PublishedEntitySnapshot, fence populationSaveFence) (bool, error) {
	ids, complete := s.changedPopulationNodes(view, fence)
	if !complete {
		return false, nil
	}
	for id := range ids {
		node, err := storage.ReadPublishedSearchNode(ctx, view, id)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return false, err
		}
		s.indexMu.RLock()
		valid := s.populationFenceHoldsLocked(fence)
		switch {
		case valid && errors.Is(err, storage.ErrNotFound):
			_, labelled := s.nodeLabels[string(id)]
			valid = !labelled && !s.nodeIndexedLocked(string(id))
		case valid:
			valid = node != nil && node.ID == id && s.nodeIndexedAsStoredLocked(node)
		}
		s.indexMu.RUnlock()
		if !valid {
			return false, nil
		}
	}
	return true, nil
}

// advancePopulationProof retires observations only after writing their
// certificate. A concurrent writer can safely leave everything for the next
// save because the certificate names the earlier files and storage cut.
func (s *Service) advancePopulationProof(fence populationSaveFence, cut storage.PublishedEntityCut) {
	s.indexMu.Lock()
	if !s.populationFenceHoldsLocked(fence) {
		s.indexMu.Unlock()
		return
	}
	p := fence.proof
	p.cut, p.changed, p.bytes = cut, nil, 0
	s.indexMu.Unlock()
	p.source.Advance(cut)
}
