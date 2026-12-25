package search

// mutationReservations retains links only while reservations overlap. A single
// pending reservation needs only the existing ID-to-generation entry.
type mutationReservations struct {
	next  uint64
	links map[uint64]mutationLink
}

type mutationLink struct {
	previous uint64
	next     uint64
}

// All reservation operations run under Service.nodeMutationMu.
func (r *mutationReservations) setLink(generation uint64, link mutationLink) {
	if link.previous == 0 && link.next == 0 {
		delete(r.links, generation)
		return
	}
	if r.links == nil {
		r.links = make(map[uint64]mutationLink)
	}
	r.links[generation] = link
}

// A generation is odd when a caller waits for the outcome of the reservation, and even
// for one that only stands for a report.
func reserveMutation[K comparable](r *mutationReservations, pending map[K]uint64, id K, awaited bool) uint64 {
	r.next += 2
	generation := r.next
	if awaited {
		generation++
	}
	if previous := pending[id]; previous != 0 {
		link := r.links[previous]
		link.next = generation
		r.setLink(previous, link)
		r.setLink(generation, mutationLink{previous: previous})
	}
	pending[id] = generation
	return generation
}

// Discard unlinks even a noncurrent reservation, so it can never be restored
// by a later discard. Isolated survivors need no link record.
func discardMutation[K comparable](r *mutationReservations, pending map[K]uint64, id K, generation uint64) {
	if generation == 0 {
		return
	}
	link, linked := r.links[generation]
	if pending[id] != generation && !linked {
		return
	}
	if link.previous != 0 {
		previous := r.links[link.previous]
		previous.next = link.next
		r.setLink(link.previous, previous)
	}
	if link.next != 0 {
		next := r.links[link.next]
		next.previous = link.previous
		r.setLink(link.next, next)
	} else if link.previous != 0 {
		pending[id] = link.previous
	} else {
		delete(pending, id)
	}
	delete(r.links, generation)
}

// completeMutation retires the reservations of id up to generation through: the state
// that was installed has their writes. A newer one stays pending. No completed
// generation or discarded reservation leaves a tombstone.
func completeMutation[K comparable](r *mutationReservations, pending map[K]uint64, id K, through uint64) {
	generation, newer := pending[id], uint64(0)
	for generation > through {
		generation, newer = r.links[generation].previous, generation
	}
	if newer == 0 {
		delete(pending, id)
	} else {
		link := r.links[newer]
		link.previous = 0
		r.setLink(newer, link)
	}
	for generation != 0 {
		link := r.links[generation]
		delete(r.links, generation)
		generation = link.previous
	}
}

// refuseMutation ends generation with a refusal of what was installed, which had the
// writes of all reservations up to through. For the reports among them that is final:
// nobody has to try the same again. A caller who waits keeps its reservation, tries for
// itself and gets its own refusal.
func refuseMutation[K comparable](r *mutationReservations, pending map[K]uint64, id K, generation, through uint64) {
	for next := pending[id]; next != 0; {
		current := next
		next = r.links[current].previous
		if current == generation || current <= through && current%2 == 0 {
			discardMutation(r, pending, id, current)
		}
	}
}

func mutationRetired[K comparable](r *mutationReservations, pending map[K]uint64, id K, generation uint64) bool {
	if generation != 0 && pending[id] == generation {
		return false
	}
	_, live := r.links[generation]
	return !live
}
