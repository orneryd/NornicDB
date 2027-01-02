package cypher

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"unsafe"
)

// mutationNamesWork owns successful temporary allocations for one projection
// owner through a complete native SettleMutationRead call. Later/view results
// never use this work; they remain resident in the owner. Failed reservations
// stay in memoryRetention and are not mistaken for an allocated/refundable body.
type mutationNamesWork struct {
	owner *mutationSiteOwner
	held  int64
	next  *mutationNamesWork
}
type mutationNamesSession struct{ first *mutationNamesWork }

func (session *mutationNamesSession) forOwner(owner *mutationSiteOwner) *mutationNamesWork {
	for work := session.first; work != nil; work = work.next {
		if work.owner == owner {
			return work
		}
	}
	bytes := int64(unsafe.Sizeof(mutationNamesWork{}))
	if err := owner.grow(bytes); err != nil {
		return nil
	}
	work := &mutationNamesWork{owner: owner, held: bytes, next: session.first}
	session.first = work
	return work
}
func (session *mutationNamesSession) close() {
	for work := session.first; work != nil; {
		next := work.next
		work.owner.memory.give(work.held)
		work.held = 0
		work.owner = nil
		work.next = nil
		work = next
	}
	session.first = nil
}

type mutationNamesAllocation struct {
	owner          *mutationSiteOwner
	work           *mutationNamesWork
	ordinals       []int
	collectedBytes int64
}

func (allocation *mutationNamesAllocation) grow(bytes int64) error {
	if err := allocation.owner.grow(bytes); err != nil {
		return err
	}
	if allocation.work != nil {
		allocation.work.held += bytes
	}
	return nil
}
func (allocation *mutationNamesAllocation) give(bytes int64) {
	allocation.owner.memory.give(bytes)
	if allocation.work != nil {
		allocation.work.held -= bytes
	}
}
func (allocation *mutationNamesAllocation) union(left, right *storage.MutationReadNames) *storage.MutationReadNames {
	result, _, err := left.UnionReserved(right, allocation.grow)
	if err != nil {
		return nil
	}
	return result
}

// collectExactSites uses the canonical compiled reads and already-selected
// ordinals. Predicates execute once in ordinal order; the second pass fills
// exact-capacity output from saved compiler indices without reevaluating them.
// This allocation mode leaves ordinary collectSites and its append strategy
// unchanged. Strings borrow immutable compiler metadata.
func (plan *mutationReadPlan) collectExactSites(allocation *mutationNamesAllocation, counts func(mutationRead) bool) (names *storage.MutationReadNames, any bool) {
	if len(allocation.ordinals) == 0 {
		return mutationPresence, false
	}
	scratchBytes := int64(len(allocation.ordinals)) * int64(unsafe.Sizeof(int(0)))
	if err := allocation.grow(scratchBytes); err != nil {
		return nil, true
	}
	defer allocation.give(scratchBytes)
	accepted := make([]int, 0, len(allocation.ordinals))
	properties, labels := 0, 0
	allLabels := false
	for _, ordinal := range allocation.ordinals {
		read := plan.reads[ordinal]
		if !counts(read) {
			continue
		}
		any = true
		switch read.kind {
		case mutationReadWhole:
			return nil, true
		case mutationReadProperty:
			properties++
		case mutationReadLabel:
			labels++
		case mutationReadLabels:
			allLabels = true
		}
		accepted = append(accepted, ordinal)
	}
	if properties == 0 && labels == 0 && !allLabels {
		return mutationPresence, any
	}
	bytes := int64(unsafe.Sizeof(storage.MutationReadNames{})) + int64(properties+labels)*stringHeaderBytes
	if err := allocation.grow(bytes); err != nil {
		return nil, true
	}
	allocation.collectedBytes = bytes
	names = &storage.MutationReadNames{AllLabels: allLabels}
	if properties > 0 {
		names.Properties = make([]string, 0, properties)
	}
	if labels > 0 {
		names.Labels = make([]string, 0, labels)
	}
	for _, ordinal := range accepted {
		read := plan.reads[ordinal]
		switch read.kind {
		case mutationReadProperty:
			names.Properties = append(names.Properties, read.name)
		case mutationReadLabel:
			names.Labels = append(names.Labels, read.name)
		}
	}
	compactMutationReadNames(names)
	return names, any
}

// unionCollected may retire only this call's unpublished local collection.
// It cannot refund an input scope's Names or any other borrowed allocation.
func (allocation *mutationNamesAllocation) unionCollected(left, right *storage.MutationReadNames) *storage.MutationReadNames {
	result, bytes, err := left.UnionReserved(right, allocation.grow)
	if result != left && allocation.collectedBytes > 0 {
		allocation.give(allocation.collectedBytes)
		allocation.collectedBytes = 0
	}
	if err != nil {
		return nil
	}
	if bytes > 0 {
		allocation.collectedBytes = bytes
	}
	return result
}

func (allocation *mutationNamesAllocation) appendLater(rows []*storage.MutationReadScope, known *storage.MutationReadScope, maximum int) ([]*storage.MutationReadScope, error) {
	if len(rows) < cap(rows) {
		return append(rows, known), nil
	}
	capacity := min(max(1, 2*cap(rows)), maximum)
	bytes := int64(capacity) * int64(unsafe.Sizeof((*storage.MutationReadScope)(nil)))
	if err := allocation.grow(bytes); err != nil {
		return rows, err
	}
	made := make([]*storage.MutationReadScope, len(rows), capacity)
	copy(made, rows)
	allocation.give(int64(cap(rows)) * int64(unsafe.Sizeof((*storage.MutationReadScope)(nil))))
	return append(made, known), nil
}
