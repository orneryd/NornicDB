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
		// A cancelled rebuild may be resumed. A completed failure, however,
		// must not send clients into a loop waiting for a build that ended.
		if _, failure := s.vectorIndexBuildState(); failure != nil &&
			!errors.Is(failure, context.Canceled) && !errors.Is(failure, context.DeadlineExceeded) {
			return fmt.Errorf("%w: %w", ErrSearchIndexFailed, failure)
		}
		return localizedError(localization.SearchIndexBuilding(), ErrSearchIndexBuilding)
	}
	if err := s.vectorStorageError(); byVector || !errors.Is(err, errVectorRow) {
		return err
	}
	return nil
}
