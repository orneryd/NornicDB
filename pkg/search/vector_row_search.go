package search

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/util"
)

// rowSelection is one state of the vector file: the rows that were in use at one instant.
// Rows are never changed, and one that is replaced or removed stays where it is until the
// file is compacted, which gives the file another layout. So a pass over a rowSelection,
// and what is read of these rows after it, is of that instant, whatever is written
// meanwhile.
type rowSelection struct {
	layout uint64
	rows   []bool // by ordinal
}

// liveRows returns the rows of all vectors there are now.
func (v *VectorFileStore) liveRows() *rowSelection {
	v.mu.RLock()
	defer v.mu.RUnlock()
	live := &rowSelection{layout: v.layout, rows: make([]bool, len(v.rowDead))}
	for ordinal, dead := range v.rowDead {
		live.rows[ordinal] = !dead
	}
	return live
}

// rowPlace is a row, and whether its product is known and not only a bound.
type rowPlace struct {
	ordinal uint32
	known   bool
}

// rowSearch finds the rows with the highest dot products with a normalized query, of
// those of one state of the file whose product is at least minimum. The hits have the ID
// of the node that the vector is of, and the number of the row.
type rowSearch struct {
	selection[rowPlace]
	store   *VectorFileStore
	query   []float32
	rows    *rowSelection
	minimum float64
	// lost is set when a row lies past the end of the file. Its vector is not known, so
	// there is no telling whether it is one of the best.
	lost error
}

// sweep makes the pass over the rows. most hits are wanted at most, as far as is known.
func (s *rowSearch) sweep(ctx context.Context, most int) error {
	coded := sync.OnceValue(func() *codedQuery {
		coded := newCodedQuery(s.query)
		coded.blind = coded.blind || len(s.query) != s.store.dimensions
		return coded
	})
	var cut atomic.Int64
	cut.Store(-1)
	var err error
	s.bounds, _, err = sweepRows(ctx, s.store, most, s.rows, func(found []exactBound[rowPlace], ordinal int64, _ float32, row []float32, code rowCode) []exactBound[rowPlace] {
		var bound float64
		switch {
		case row != nil:
			bound = vector.DotProduct(s.query, row)
		case code != nil:
			_, highest := coded().product(code, func(highest float64) bool { return !(highest < s.minimum) })
			bound = highest
		default:
			cut.Store(ordinal)
			return found
		}
		if !(bound >= s.minimum) {
			return found
		}
		return append(found, exactBound[rowPlace]{place: rowPlace{ordinal: uint32(ordinal), known: row != nil}, bound: atLeast32(bound)}) // a known product is a float32 already
	})
	if ordinal := cut.Load(); ordinal >= 0 {
		s.cutOff(ordinal)
	}
	return err
}

func (s *rowSearch) cutOff(ordinal int64) {
	s.lost = fmt.Errorf("search: row %d of the vector file is cut off: %w", ordinal, io.ErrUnexpectedEOF)
}

// resolve implements hitSource: it reads the rows whose product is not known, a block
// at a time, so that writes go on.
func (s *rowSearch) resolve(ctx context.Context, bounds []exactBound[rowPlace]) error {
	keys := make([]vectorEntryID, 0, min(len(bounds), exactBlock))
	var unread []uint32
	var places []int
	for start := 0; start < len(bounds); start += exactBlock {
		if err := ctx.Err(); err != nil {
			return err
		}
		block := bounds[start:min(start+exactBlock, len(bounds))]
		keys, unread, places = keys[:0], unread[:0], places[:0]
		if err := s.store.withLayout(s.rows.layout, func() {
			for _, found := range block {
				keys = append(keys, s.store.rowKeys[found.place.ordinal])
			}
		}); err != nil {
			return err
		}
		found := func(i int, score float64) {
			block[i].place.known = true
			if id, ok := vectorEntryOwner(keys[i].entryKeyString()); ok && score >= s.minimum {
				s.add(exactHit{id: id, score: score, row: int64(block[i].place.ordinal)})
			}
		}
		for i := range block {
			if block[i].place.known {
				found(i, float64(block[i].bound))
			} else {
				unread, places = append(unread, block[i].place.ordinal), append(places, i)
			}
		}
		if err := s.store.visitPlaces(ctx, s.rows, unread, func(float32) bool { return true }, func(i int, row []float32, _ float32) {
			found(places[i], vector.DotProduct(s.query, row))
		}); err != nil {
			return err
		}
		for _, i := range places {
			if !block[i].place.known { // it was not visited
				s.cutOff(int64(block[i].place.ordinal))
			}
		}
	}
	return nil
}

// scoreNode implements hitSource. Every hit of a row has its score from the file.
func (s *rowSearch) scoreNode(context.Context, string) error { return nil }

// written implements hitSource: a write changes no row.
func (s *rowSearch) written() bool { return false }

// admit implements hitSource.
func (s *rowSearch) admit(_ context.Context, hit exactHit, _ int) (given exactHit, admitted bool, err error) {
	return hit, true, nil
}

// bestRows returns the k best vectors whose dot product with the normalized query is at
// least minimum, of the instant at which it begins, and how many there are of them; when
// there are more than k, that number is only more than k.
func (v *VectorFileStore) bestRows(ctx context.Context, query []float32, k int, minimum float64) ([]Candidate, int, error) {
	for {
		best, population, err := v.bestRowsOf(ctx, v.liveRows(), query, k, minimum)
		if !errors.Is(err, errVectorsMoved) {
			return best, population, err
		}
		// the file was compacted meanwhile
	}
}

func (v *VectorFileStore) bestRowsOf(ctx context.Context, rows *rowSelection, query []float32, k int, minimum float64) ([]Candidate, int, error) {
	search := &rowSearch{store: v, query: query, rows: rows, minimum: minimum}
	search.source = search
	if err := search.sweep(ctx, k); err != nil {
		return nil, 0, err
	}
	if err := exactStep(ctx, "selection"); err != nil {
		return nil, 0, err
	}
	if err := search.choose(ctx, util.SaturatingAdd(k, 1)); err != nil {
		return nil, 0, err
	}
	if search.lost != nil {
		return nil, 0, search.lost
	}
	hits := search.chosen
	best := make([]Candidate, min(k, len(hits)))
	err := v.withLayout(rows.layout, func() {
		for i, hit := range hits[:len(best)] {
			best[i] = Candidate{ID: v.rowKeys[hit.row].entryKeyString(), Score: hit.score}
		}
	})
	return best, len(hits), err
}
