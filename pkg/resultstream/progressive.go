package resultstream

import (
	"context"
	"sync"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// ExpandFunc returns the complete ranked prefix available at depth. The
// returned prefix must preserve every previously returned row at its index.
type ExpandFunc func(ctx context.Context, depth int) (rows [][]any, exhausted bool, err error)

// Progressive grows a replayable row prefix only when buffered rows cannot
// satisfy a pull. Expansion work runs without registry locks.
type Progressive struct {
	mu        sync.RWMutex
	rows      [][]any
	depth     int
	exhausted bool
	closed    bool
	expanding chan struct{}
	begin     func() ExpandFunc
	growthOK  func() bool
}

// NewProgressive constructs a progressively expandable stream.
func NewProgressive(initial [][]any, exhausted bool, initialDepth int, expand ExpandFunc) (*Progressive, error) {
	if !exhausted && expand == nil {
		return nil, ErrInvalidPosition
	}
	return NewProgressivePerPull(initial, exhausted, initialDepth, func() ExpandFunc { return expand })
}

// NewProgressivePerPull is NewProgressive for an expansion that belongs to one Pull: begin is called
// when a Pull needs its first expansion, and what it returns makes all expansions of that Pull.
func NewProgressivePerPull(initial [][]any, exhausted bool, initialDepth int, begin func() ExpandFunc) (*Progressive, error) {
	if initialDepth < len(initial) || (!exhausted && begin == nil) {
		return nil, ErrInvalidPosition
	}
	return &Progressive{
		rows:      initial,
		depth:     max(initialDepth, 1),
		exhausted: exhausted,
		begin:     begin,
	}, nil
}

// Pull returns a full ready page immediately. Expansion runs only when the
// requested page is not yet available; HasMore includes unfinished population.
func (s *Progressive) Pull(ctx context.Context, position uint64, n int) (*Page, error) {
	if n <= 0 {
		return nil, ErrInvalidPageSize
	}
	var expand ExpandFunc
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.RLock()
		if s.closed {
			s.mu.RUnlock()
			return nil, ErrClosed
		}
		if position > uint64(len(s.rows)) {
			s.mu.RUnlock()
			return nil, ErrInvalidPosition
		}
		end := position + uint64(n)
		if end > uint64(len(s.rows)) {
			end = uint64(len(s.rows))
		}
		needLookahead := end-position < uint64(n) && !s.exhausted
		if !needLookahead {
			page := s.pageLocked(position, end)
			s.mu.RUnlock()
			return page, nil
		}
		s.mu.RUnlock()

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, ErrClosed
		}
		if position > uint64(len(s.rows)) {
			s.mu.Unlock()
			return nil, ErrInvalidPosition
		}
		end = position + uint64(n)
		if end > uint64(len(s.rows)) {
			end = uint64(len(s.rows))
		}
		needLookahead = end-position < uint64(n) && !s.exhausted
		if !needLookahead {
			page := s.pageLocked(position, end)
			s.mu.Unlock()
			return page, nil
		}
		if s.expanding != nil {
			done := s.expanding
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-done:
				continue
			}
		}

		target := s.depth * 2
		minimum := int(end) + 1
		if target < minimum {
			target = minimum
		}
		done := make(chan struct{})
		s.expanding = done
		begin := s.begin
		s.mu.Unlock()

		if expand == nil {
			expand = begin()
		}
		rows, exhausted, err := expand(ctx, target)

		s.mu.Lock()
		if s.closed {
			err = ErrClosed
		} else if err == nil {
			if len(rows) < len(s.rows) {
				err = ErrInvalidPosition
			} else if s.growthOK != nil && !s.growthOK() {
				err = ErrCapacity
			} else {
				s.rows = rows
				s.depth = target
				s.exhausted = exhausted
			}
		}
		s.expanding = nil
		close(done)
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// SetRetainedBytesGrowthGuard installs admission checked before expansion is
// published. It is intended for the owning registry.
func (s *Progressive) SetRetainedBytesGrowthGuard(growthOK func() bool) {
	s.mu.Lock()
	s.growthOK = growthOK
	s.mu.Unlock()
}

func (s *Progressive) pageLocked(position, end uint64) *Page {
	hasMore := end < uint64(len(s.rows)) || !s.exhausted
	page := &Page{
		// Replay retains the source rows. Each caller owns its delivered page,
		// including nested values and the slice capacity beyond this page.
		Rows:     storage.CopyRows(s.rows[position:end]),
		Position: position,
		Next:     end,
		HasMore:  hasMore,
	}
	if s.exhausted {
		total := uint64(len(s.rows))
		page.Total = &total
	}
	return page
}

// Close releases references retained by the stream.
func (s *Progressive) Close() error {
	s.mu.Lock()
	s.closed = true
	s.rows = nil
	s.begin = nil
	s.growthOK = nil
	s.mu.Unlock()
	return nil
}
