package search

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// documentKind is what the search API's types filter reads of a node: its
// labels and its lower-case "type" property.
type documentKind struct {
	labels   []string
	nodeType string
	hasType  bool
}

// matches is the search API's label-or-type-property test.
func (kind documentKind) matches(types []string) bool {
	return slices.ContainsFunc(types, func(wanted string) bool {
		return kind.hasType && strings.EqualFold(kind.nodeType, wanted) ||
			slices.ContainsFunc(kind.labels, func(label string) bool { return strings.EqualFold(label, wanted) })
	})
}

// documentKinds keeps the number of a node's kind beside its slot in the word
// index, so a types filter compares a number for each posting instead of
// looking up the node's labels by the text of its ID. There are as many
// numbers as different kinds, usually a few.
//
// Service.nodeLabels and Service.nodeTypes stay the owner of what a node is.
// A slot's number is a memo of them, filled by the first search that meets the
// slot: 0 means not read yet. Every writer of those maps holds
// Service.indexMu and forgets the memo (forget, reset); searches hold indexMu
// for reading, so a number never outlives the labels it stands for.
type documentKinds struct {
	mu      sync.Mutex
	numbers map[string]uint32
	kinds   []documentKind // kinds[number-1]
	// slots belongs to one generation of one index's slots.
	index      *FulltextIndexV2
	generation uint64
	slots      []uint32 // atomic
}

// slotsOf returns the memo for index, which the caller holds read-locked.
func (k *documentKinds) slotsOf(index *FulltextIndexV2) []uint32 {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.index != index || k.generation != index.slotGeneration {
		k.index, k.generation, k.slots = index, index.slotGeneration, nil
	}
	if documents := len(index.docNumToID); documents > len(k.slots) {
		// Room for later documents, so not every search after a write grows it. A
		// search that still uses the shorter memo only fills that one in vain.
		grown := make([]uint32, documents+documents/8)
		for slot := range k.slots {
			grown[slot] = atomic.LoadUint32(&k.slots[slot])
		}
		k.slots = grown
	}
	return k.slots
}

// number returns kind's number, giving it one when it has none.
func (k *documentKinds) number(kind documentKind) uint32 {
	var key strings.Builder
	for _, label := range kind.labels {
		key.WriteString(label)
		key.WriteByte(0)
	}
	if kind.hasType {
		key.WriteByte(1)
		key.WriteString(kind.nodeType)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if number, ok := k.numbers[key.String()]; ok {
		return number
	}
	if k.numbers == nil {
		k.numbers = make(map[string]uint32)
	}
	k.kinds = append(k.kinds, kind)
	number := uint32(len(k.kinds))
	k.numbers[key.String()] = number
	return number
}

func (k *documentKinds) kind(number uint32) documentKind {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.kinds[number-1]
}

// forget drops the memo of one node whose labels or type changed. The caller
// holds Service.indexMu.
func (k *documentKinds) forget(nodeID string) {
	k.mu.Lock()
	index, slots, kinds := k.index, k.slots, len(k.kinds)
	k.mu.Unlock()
	if index == nil {
		return
	}
	if kinds > 1024+2*len(slots) {
		// Kinds no node has any more are given up together.
		k.reset()
		return
	}
	if slot, ok := index.documentSlot(nodeID); ok && int(slot) < len(slots) {
		atomic.StoreUint32(&slots[slot], 0)
	}
}

// reset drops every memo, for a writer that replaced the labels of all nodes.
// The caller holds Service.indexMu.
func (k *documentKinds) reset() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.numbers, k.kinds, k.index, k.slots = nil, nil, nil, nil
}

// typeAdmission decides one search's types filter for the documents of index.
// Service.indexMu is held for reading while it is used, and index is
// read-locked during admits.
type typeAdmission struct {
	service *Service
	index   *FulltextIndexV2
	types   []string
	slots   []uint32
	// verdicts holds one decision per kind number: 0 undecided, 1 admitted,
	// 2 rejected.
	verdicts []uint8
	// undecided is whether a document of a node without metadata was admitted,
	// which only its stored node can decide.
	undecided bool
}

func (a *typeAdmission) admits(slot uint32) bool {
	if a.slots == nil {
		a.slots = a.service.documentKinds.slotsOf(a.index)
	}
	number := atomic.LoadUint32(&a.slots[slot])
	if number == 0 {
		id := a.index.docNumToID[slot]
		labels, known := a.service.nodeLabels[id]
		if !known {
			a.undecided = true
			return true
		}
		nodeType, hasType := a.service.nodeTypes[id]
		number = a.service.documentKinds.number(documentKind{labels: labels, nodeType: nodeType, hasType: hasType})
		atomic.StoreUint32(&a.slots[slot], number)
	}
	if missing := int(number) + 1 - len(a.verdicts); missing > 0 {
		a.verdicts = append(a.verdicts, make([]uint8, missing)...)
	}
	if a.verdicts[number] == 0 {
		a.verdicts[number] = 2
		if a.service.documentKinds.kind(number).matches(a.types) {
			a.verdicts[number] = 1
		}
	}
	return a.verdicts[number] == 1
}

// searchTypes is index's ranked search over the documents of the wanted types.
// Results the index metadata decided say so (indexResult.typed), so no later
// step decides them again. A node with no metadata is returned undecided.
func (s *Service) searchTypes(index *FulltextIndexV2, query string, limit int, types []string) []indexResult {
	// Lock order indexMu -> index lock, as index writes take them.
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	admission := typeAdmission{service: s, index: index, types: types}
	results := index.searchSlots(query, limit, admission.admits)
	for position := range results {
		known := true
		if admission.undecided {
			_, known = s.nodeLabels[results[position].ID]
		}
		results[position].typed = known
	}
	return results
}
