package search

import (
	"cmp"
	"container/heap"
	"context"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// hitSource is what a selection takes its hits from.
type hitSource[at any] interface {
	// resolve adds the hits of the vectors at these places (add), or their nodes as far
	// as only the stored values can score them (nodes).
	resolve(ctx context.Context, bounds []exactBound[at]) error
	// scoreNode adds the hit of such a node.
	scoreNode(ctx context.Context, id string) error
	// written reports whether nodes were written since the search began: every node can
	// come again then.
	written() bool
	// admit decides about a hit whose turn has come, as number place of the answer: what
	// to give out, and whether.
	admit(ctx context.Context, hit exactHit, place int) (given exactHit, admitted bool, err error)
}

// selection is the one owner of which hits an answer has and in which order: the best
// bound is looked at first, only as far as hits are needed, and a hit is given out when
// nothing left can come before it (exactHit.before). A node is given out once.
type selection[at any] struct {
	source hitSource[at]
	// bounds are the vectors not looked at yet. nodes are the nodes that only their
	// stored values can score, a heap with the bound as the score.
	bounds boundHeap[at]
	nodes  hitHeap
	// known are the hits found and not given out yet: a heap once ordered is set, and in
	// order while sorted is. late is set when a hit has come after they were sorted.
	known                         hitHeap
	heaped, ordered, sorted, late bool
	images                        int // how many of known have an image
	// chosen are the hits given out, in order. again has those of them that can come
	// again: all of them once complete is set.
	chosen   []exactHit
	again    map[string]struct{}
	complete bool
}

// add takes a hit that waits for its turn.
func (s *selection[at]) add(hit exactHit) {
	if s.sorted { // a sorted list is a heap too
		s.sorted, s.late, s.ordered = false, true, true
	}
	if hit.image != nil {
		s.images++
	}
	if s.ordered {
		heap.Push(&s.known, hit)
	} else {
		s.known = append(s.known, hit)
	}
}

func (s *selection[at]) comesAgain(id string) {
	if s.again == nil {
		s.again = make(map[string]struct{})
	}
	s.again[id] = struct{}{}
}

// choose gives out the best hits (chosen) until there are count of them, or no more. It
// goes on where the last call ended.
func (s *selection[at]) choose(ctx context.Context, count int) error {
	for len(s.chosen) < count {
		if err := ctx.Err(); err != nil {
			return err
		}
		if all := len(s.bounds)+len(s.nodes) == 0; all && !s.sorted && !s.late {
			// Nothing is added any more: a sorted list gives out many hits faster.
			slices.SortFunc(s.known, exactHit.compare)
			s.sorted = true
		} else if !s.sorted && !s.ordered {
			heap.Init(&s.known)
			s.ordered = true
		}
		// A vector or a node whose bound equals the next score is looked at first:
		// it can have that score and a lower ID.
		if len(s.nodes) > 0 && (len(s.bounds) == 0 || s.heaped && !(s.nodes[0].score < float64(s.bounds[0].bound))) &&
			(len(s.known) == 0 || !(s.nodes[0].score < s.known[0].score)) {
			if err := s.source.scoreNode(ctx, heap.Pop(&s.nodes).(exactHit).id); err != nil {
				return err
			}
			continue
		}
		if len(s.bounds) > 0 && (!s.heaped || len(s.known) == 0 || !(float64(s.bounds[0].bound) < s.known[0].score)) {
			needed := max(count-len(s.chosen), 64)
			if needed >= len(s.bounds) {
				rest := s.bounds
				s.bounds = nil
				if err := s.source.resolve(ctx, rest); err != nil {
					return err
				}
				continue
			}
			if !s.heaped {
				heap.Init(&s.bounds)
				s.heaped = true
			}
			best := make([]exactBound[at], 0, needed)
			for range needed {
				best = append(best, heap.Pop(&s.bounds).(exactBound[at]))
			}
			if err := s.source.resolve(ctx, best); err != nil {
				return err
			}
			continue
		}
		if len(s.known) == 0 {
			break
		}
		next := s.known[0]
		if s.sorted {
			s.known = s.known[1:]
		} else {
			heap.Pop(&s.known)
		}
		if next.image != nil {
			s.images--
		}
		if !s.complete && s.source.written() {
			s.complete = true
			for _, hit := range s.chosen {
				s.comesAgain(hit.id)
			}
		}
		if _, done := s.again[next.id]; done {
			continue
		}
		given, admitted, err := s.source.admit(ctx, next, len(s.chosen))
		if err != nil {
			return err
		}
		if !admitted {
			continue
		}
		if next.again || s.complete {
			s.comesAgain(next.id)
		}
		s.chosen = append(s.chosen, given)
	}
	return ctx.Err() // also when it came during the last filter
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
	row     int64 // of the vector file, for a hit of a rowSearch
	// image is that stored node, as long as it is kept (keep).
	image *storage.Node
}

// HitBefore is the order of the hits of every vector search: the higher score first, and
// among equal scores the lower ID of the node or relationship.
func HitBefore(score float64, id string, otherScore float64, otherID string) bool {
	return score > otherScore || score == otherScore && id < otherID
}

// before is HitBefore, and among rows of one node with one score the order of the file: the
// order in which they were read depends on what is in memory.
func (h exactHit) before(other exactHit) bool {
	if h.score == other.score && h.id == other.id {
		return h.row < other.row
	}
	return HitBefore(h.score, h.id, other.score, other.id)
}

// vectorBefore is HitBefore for vectors, by the ID of their nodes: the keys of the vectors
// have another order. It tells apart those of one node too.
func vectorBefore(a, b Candidate) bool {
	if a.Score != b.Score || a.ID == b.ID {
		return a.Score > b.Score
	}
	first, _ := vectorEntryOwner(a.ID)
	second, _ := vectorEntryOwner(b.ID)
	if first == second {
		return a.ID < b.ID
	}
	return HitBefore(a.Score, first, b.Score, second)
}

// compareVectors orders vectors by vectorBefore. One whose score is no number comes last.
func compareVectors(a, b Candidate) int {
	switch order := cmp.Compare(b.Score, a.Score); {
	case order != 0:
		return order
	case vectorBefore(a, b):
		return -1
	case vectorBefore(b, a):
		return 1
	}
	return 0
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
