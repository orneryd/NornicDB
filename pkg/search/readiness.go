package search

import (
	"context"
	"errors"
	"fmt"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// ErrSearchIndexFailed identifies an unsuccessful build with no usable index.
// A search retry alone cannot correct the build failure.
var ErrSearchIndexFailed = errors.New("search index build failed")

// prepareSearchRead is the common full-search read boundary. Live-only scalar
// vector reads retain their established contract and do not enter this boundary.
// A saved vector that could not be read concerns only a search by vector.
func (s *Service) prepareSearchRead(ctx context.Context, byVector bool) error {
	if err := s.EnsureWarm(ctx); err != nil {
		return err
	}
	if s.buildRequired.Load() && !s.IsReady() {
		return s.notReadyError()
	}
	if err := s.vectorStorageError(); byVector || !errors.Is(err, errVectorRow) {
		return err
	}
	return nil
}

// notReadyError is why a service without usable indexes refuses a read.
func (s *Service) notReadyError() error {
	// A cancelled rebuild may be resumed. A completed failure, however,
	// must not send clients into a loop waiting for a build that ended.
	if _, failure := s.vectorIndexBuildState(); failure != nil &&
		!errors.Is(failure, context.Canceled) && !errors.Is(failure, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ErrSearchIndexFailed, failure)
	}
	return localizedError(localization.SearchIndexBuilding(), ErrSearchIndexBuilding)
}

// beginComparedRead admits a read of the indexes a build fills. Every way into them
// passes it, those that do not wait for readiness too: it refuses the read while
// the service holds saved entries that no build has found equal to the stored
// nodes, also after a build that failed before it had. end refuses the answer of a
// read during which such entries were loaded.
func (s *Service) beginComparedRead() (end func() error, err error) {
	began := s.savedLoads.Load()
	if began%2 == 1 {
		return nil, s.notReadyError()
	}
	return func() error {
		if s.savedLoads.Load() != began {
			return s.notReadyError()
		}
		return nil
	}, nil
}

// beginSavedLoad and endSavedLoad enclose the time in which the service holds saved
// entries that may be outdated. The build that loads them ends it, once it has
// compared or discarded them; if it fails before, the next one does. The caller
// owns buildMu.
func (s *Service) beginSavedLoad() {
	if !s.savedUncompared() {
		s.savedLoads.Add(1)
	}
}

func (s *Service) endSavedLoad() {
	if s.savedUncompared() {
		s.savedLoads.Add(1)
	}
}

func (s *Service) savedUncompared() bool { return s.savedLoads.Load()%2 == 1 }
