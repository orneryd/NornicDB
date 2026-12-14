package nornicdb

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/stretchr/testify/require"
)

// A search that reports the initial index build as still running is retried
// once after the build; any other error is returned as it is.
func TestSearchAfterInitialBuild(t *testing.T) {
	db, err := Open("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()

	calls := 0
	want := &search.SearchResponse{Query: "q"}
	response, err := db.searchAfterInitialBuild(ctx, func() (*search.SearchResponse, error) {
		calls++
		if calls == 1 {
			return nil, search.ErrSearchIndexBuilding
		}
		return want, nil
	})
	require.NoError(t, err)
	require.Same(t, want, response)
	require.Equal(t, 2, calls)

	calls = 0
	other := errors.New("forced search failure")
	_, err = db.searchAfterInitialBuild(ctx, func() (*search.SearchResponse, error) {
		calls++
		return nil, other
	})
	require.ErrorIs(t, err, other)
	require.Equal(t, 1, calls)
}

func TestSearchAfterInitialBuildReturnsBuildFailure(t *testing.T) {
	db, err := Open("", plaintextTestConfig())
	require.NoError(t, err)
	defer db.Close()
	name := db.defaultDatabaseName()
	entry := &dbSearchService{dbName: name}
	failure := errors.New("initial build failed")
	entry.build.Do(func() error { return failure })
	db.searchServicesMu.Lock()
	db.searchServices[name] = entry
	db.searchServicesMu.Unlock()

	calls := 0
	response, err := db.searchAfterInitialBuild(t.Context(), func() (*search.SearchResponse, error) {
		calls++
		return nil, search.ErrSearchIndexBuilding
	})
	require.ErrorIs(t, err, failure)
	require.Nil(t, response)
	require.Equal(t, 1, calls)
}
