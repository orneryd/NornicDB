package search

import (
	"sync"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// hitPresence is the search's memory of which indexed nodes storage was seen to
// hold (storage.NodePresence). A node's number there is its document's slot in
// the word index, so the memory belongs to one generation of one index's slots.
type hitPresence struct {
	mu         sync.Mutex
	index      *FulltextIndexV2
	generation uint64
	presence   *storage.NodePresence
}

// presenceSelection asks storage which of the hits ids exist, with that memory
// when there is one for this engine and index. slots are where the word index
// found the hits; a hit without a valid one is looked up.
func (s *Service) presenceSelection(ids []storage.NodeID, slots []uint32) storage.NodeSelection {
	selection := storage.NodeSelection{IDs: ids, Presence: true}
	index, ok := s.fulltext().(*FulltextIndexV2)
	if !ok {
		return selection
	}
	index.mu.RLock()
	defer index.mu.RUnlock()
	selection.Seen = s.hitPresence.of(s.engine, index)
	if selection.Seen == nil {
		return selection
	}
	numbers := make([]uint32, len(ids))
	for position, id := range ids {
		if position < len(slots) && index.holdsSlotLocked(slots[position], id) {
			numbers[position] = slots[position]
		} else if slot, indexed := index.docIDToNum[string(id)]; indexed {
			numbers[position] = slot
		} else {
			numbers[position] = storage.NodeWithoutNumber
		}
	}
	selection.Numbers = numbers
	generation := index.slotGeneration
	selection.Recheck = func(known []bool) {
		index.mu.RLock()
		defer index.mu.RUnlock()
		if index.slotGeneration != generation {
			// All slots were given anew. The memory may have taken a change in when
			// the node had no slot or another one, and its old slot can be its own again.
			clear(known)
			return
		}
		// Within a generation no slot is given twice, not to the same node either.
		for position := range known {
			known[position] = known[position] && index.holdsSlotLocked(numbers[position], ids[position])
		}
	}
	return selection
}

// holdsSlotLocked reports whether slot is still the document slot of id.
func (f *FulltextIndexV2) holdsSlotLocked(slot uint32, id storage.NodeID) bool {
	return int(slot) < len(f.docNumToID) && f.docNumToID[slot] == string(id)
}

// reset gives up the memory, for a word index that is emptied.
func (p *hitPresence) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.index, p.presence = nil, nil
}

// of returns the memory for index's present slots. The caller holds index
// read-locked.
func (p *hitPresence) of(engine storage.Engine, index *FulltextIndexV2) *storage.NodePresence {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.index != index || p.generation != index.slotGeneration {
		p.index, p.generation = index, index.slotGeneration
		p.presence = storage.NewNodePresence(engine, func(id storage.NodeID) (uint32, bool) { return index.documentSlot(string(id)) })
	}
	return p.presence
}
