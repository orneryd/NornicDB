package search

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A guided continuation whose path selection reads adjacency must hold a
// service read ticket, so Close cancels that read and waits for it to return.
type guidedLifetimeBlockingEngine struct {
	storage.Engine
	started chan struct{}
	release chan struct{}
	once    sync.Once
	readErr chan error
}

func (e *guidedLifetimeBlockingEngine) ReadAdjacentEdges(ctx context.Context, r storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	e.once.Do(func() {
		close(e.started)
		<-e.release
	})
	if err := ctx.Err(); err != nil {
		select {
		case e.readErr <- err:
		default:
		}
		return nil, err
	}
	return e.Engine.ReadAdjacentEdges(ctx, r)
}

// Guided selection must authorize node candidates before it scores fields or
// expands a candidate's adjacency.
type guidedReadCountingEngine struct {
	storage.Engine
	expansions atomic.Int32
}

func (e *guidedReadCountingEngine) ReadAdjacentEdges(ctx context.Context, r storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	e.expansions.Add(1)
	return e.Engine.ReadAdjacentEdges(ctx, r)
}

// TestSearchTextContinuationGuidedFieldsUsesTruncatedChunkEmbedding pins the
// query vector handed to guided.fields when NORNICDB_SEARCH_QUERY_MAX_CHUNKS
// truncates a multi-chunk query to its first chunk. The search actually embeds
// and searches the kept chunk text, so field scoring must reuse that vector,
// not look up the original untruncated query string.
func TestSearchTextContinuationGuidedFieldsUsesTruncatedChunkEmbedding(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	t.Setenv(EnvSearchQueryMaxChunks, "1")
	t.Setenv(EnvSearchQueryChunkOverflow, "truncate")

	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "nornic")
	createNode := func(id storage.NodeID, v []float32) {
		t.Helper()
		_, err := engine.CreateNode(t.Context(), &storage.Node{
			ID:              id,
			NamedEmbeddings: map[string][]float32{"title": v, "body": v},
		})
		require.NoError(t, err)
	}
	createNode("a", []float32{0, 1})
	createNode("b", []float32{1, 1})
	createNode("c", []float32{2, 1})
	for _, id := range []storage.NodeID{"a", "b"} {
		require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{
			ID:         storage.EdgeID("c-" + string(id)),
			StartNode:  "c",
			EndNode:    id,
			Type:       "A",
			Properties: map[string]any{"validFrom": "2026-01-01", "validTo": "2026-02-01"},
		}))
	}

	service := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })

	options := DefaultSearchOptions()
	options.Limit = 2
	guide, err := ParseGuidedTraversal(map[string]any{
		"type":   "A",
		"asOf":   "2026-01-03",
		"fields": true,
	}, options.Limit)
	require.NoError(t, err)
	options.Guided = guide

	var embedded []string
	chunkQuery := func(context.Context, string) ([]string, error) {
		return []string{"first chunk", "second chunk"}, nil
	}
	embedQuery := func(_ context.Context, text string) ([]float32, error) {
		embedded = append(embedded, text)
		if text == "first chunk" {
			return []float32{1, 0}, nil
		}
		return []float32{0, 1}, nil
	}
	var searchedQuery string
	var searchedEmbedding []float32
	searchQuery := func(_ context.Context, query string, embedding []float32, _ *SearchOptions) (*SearchResponse, error) {
		searchedQuery = query
		searchedEmbedding = append([]float32(nil), embedding...)
		return &SearchResponse{
			Results: []SearchResult{
				{ID: "a", NodeID: "a", Score: 3},
				{ID: "b", NodeID: "b", Score: 2},
				{ID: "c", NodeID: "c", Score: 1},
			},
			SearchMethod:       "test",
			RetrievalExhausted: true,
		}, nil
	}

	page, err := service.SearchTextContinuation(
		t.Context(),
		"original long query",
		options,
		SearchContinuationRequest{
			Owner:    "alice",
			Database: "nornic",
			Mode:     SearchContinuationRanked,
			N:        2,
		},
		chunkQuery,
		embedQuery,
		searchQuery,
		ChunkedSearchErrorPolicy{},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"first chunk"}, embedded)
	require.Equal(t, "first chunk", searchedQuery)
	require.Equal(t, []float32{1, 0}, searchedEmbedding)
	require.Equal(t, 2, page.QueryChunksTotal)
	require.Equal(t, 1, page.QueryChunksSearched)
	// q={1,0} ranks c, b, a by title/body fields. c is the bridge and b the
	// best destination; a would be selected instead with q={0,1}.
	require.Equal(t, []string{"c", "b"}, continuationResultIDs(page.Results))
}

// TestSearchTextContinuationGuidedOwnsServiceReadLifetime stages path
// selection inside adjacency read, starts Close, and verifies that Close does
// not return while the guided read is outstanding and that service shutdown
// cancels the read context passed to path selection.
func TestSearchTextContinuationGuidedOwnsServiceReadLifetime(t *testing.T) {
	t.Setenv(guidedEnv, "true")

	base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	db := storage.NewNamespacedEngine(base, "test")
	for _, id := range []storage.NodeID{"c", "a", "b"} {
		_, err := db.CreateNode(t.Context(), &storage.Node{ID: id})
		require.NoError(t, err)
	}
	for _, id := range []storage.NodeID{"a", "b"} {
		require.NoError(t, db.CreateEdge(t.Context(), &storage.Edge{
			ID:        storage.EdgeID("c-" + string(id)),
			StartNode: "c",
			EndNode:   id,
			Type:      "A",
		}))
	}

	blocking := &guidedLifetimeBlockingEngine{
		Engine:  db,
		started: make(chan struct{}),
		release: make(chan struct{}),
		readErr: make(chan error, 1),
	}
	release := sync.OnceFunc(func() { close(blocking.release) })

	service := NewService(blocking, 2, nil)
	options := DefaultSearchOptions()
	options.Limit = 2
	guide, err := ParseGuidedTraversal(map[string]any{
		"startId":  "c",
		"type":     "A",
		"maxDepth": 1,
	}, options.Limit)
	require.NoError(t, err)
	options.Guided = guide

	searchQuery := func(context.Context, string, []float32, *SearchOptions) (*SearchResponse, error) {
		return &SearchResponse{
			Results: []SearchResult{
				{ID: "a", NodeID: "a", Score: 2},
				{ID: "b", NodeID: "b", Score: 1},
			},
			SearchMethod:       "test",
			RetrievalExhausted: true,
		}, nil
	}
	type searchResult struct {
		page *SearchContinuationPage
		err  error
	}
	searched := make(chan searchResult, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		page, searchErr := service.SearchTextContinuation(
			context.Background(),
			"query",
			options,
			SearchContinuationRequest{
				Owner:    "alice",
				Database: "test",
				Mode:     SearchContinuationRanked,
				N:        2,
			},
			nil,
			nil,
			searchQuery,
			ChunkedSearchErrorPolicy{},
		)
		searched <- searchResult{page: page, err: searchErr}
	}()
	t.Cleanup(func() {
		release()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("guided continuation goroutine did not return during cleanup")
		}
		require.NoError(t, service.Close())
	})

	select {
	case <-blocking.started:
	case <-time.After(5 * time.Second):
		t.Fatal("guided path selection never reached its adjacency read")
	}

	closed := make(chan error, 1)
	go func() { closed <- service.Close() }()

	earlyClose := false
	select {
	case <-closed:
		earlyClose = true
	case <-time.After(200 * time.Millisecond):
	}

	release()

	var observedReadErr error
	select {
	case observedReadErr = <-blocking.readErr:
	case <-time.After(5 * time.Second):
		t.Fatal("guided path selection read did not observe service shutdown")
	}
	var got searchResult
	select {
	case got = <-searched:
	case <-time.After(5 * time.Second):
		t.Fatal("guided continuation did not return after service shutdown")
	}
	if earlyClose {
		t.Fatalf("Service.Close returned before the guided path selection read completed (read context error: %v)", observedReadErr)
	}
	require.ErrorIs(t, observedReadErr, context.Canceled)
	require.ErrorIs(t, got.err, context.Canceled)
	require.Nil(t, got.page)
	select {
	case closeErr := <-closed:
		require.NoError(t, closeErr)
	case <-time.After(5 * time.Second):
		t.Fatal("Service.Close did not finish after the guided read returned")
	}
}

// TestSearchTextContinuationGuidedAuthorizePrecedesSelection verifies that
// SearchContinuationRequest.AuthorizeNode gates guided node candidates before
// guided.fields scoring or adjacency traversal. A denied or failing candidate
// must not be scored or expanded and later hydration is not the first check.
func TestSearchTextContinuationGuidedAuthorizePrecedesSelection(t *testing.T) {
	t.Setenv(guidedEnv, "true")

	newFixture := func(t *testing.T) (*guidedReadCountingEngine, storage.Engine) {
		t.Helper()
		base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
		db := storage.NewNamespacedEngine(base, "nornic")
		counting := &guidedReadCountingEngine{Engine: db}
		return counting, db
	}

	t.Run("fields authorization precedes named embedding scoring", func(t *testing.T) {
		counting, db := newFixture(t)
		_, err := db.CreateNode(t.Context(), &storage.Node{ID: "denied"})
		require.NoError(t, err)
		_, err = db.CreateNode(t.Context(), &storage.Node{
			ID:              "allowed",
			NamedEmbeddings: map[string][]float32{"title": {1, 0}, "body": {1, 0}},
		})
		require.NoError(t, err)
		service := NewService(counting, 2, nil)
		t.Cleanup(func() { require.NoError(t, service.Close()) })

		options := DefaultSearchOptions()
		options.Limit = 2
		guide, err := ParseGuidedTraversal(map[string]any{
			"type":   "A",
			"asOf":   "2026-01-03",
			"fields": true,
		}, options.Limit)
		require.NoError(t, err)
		options.Guided = guide

		var mu sync.Mutex
		var authorized []string
		request := SearchContinuationRequest{
			Owner:    "alice",
			Database: "nornic",
			Mode:     SearchContinuationRanked,
			N:        2,
			AuthorizeNode: func(node *storage.Node) (bool, error) {
				mu.Lock()
				authorized = append(authorized, string(node.ID))
				mu.Unlock()
				return node.ID != "denied", nil
			},
		}
		searchQuery := func(context.Context, string, []float32, *SearchOptions) (*SearchResponse, error) {
			return &SearchResponse{
				Results: []SearchResult{
					{ID: "denied", NodeID: "denied", Score: 2},
					{ID: "allowed", NodeID: "allowed", Score: 1},
				},
				SearchMethod:       "test",
				RetrievalExhausted: true,
			}, nil
		}
		embedQuery := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
		_, err = service.SearchTextContinuation(
			context.Background(), "query", options, request,
			nil, embedQuery, searchQuery, ChunkedSearchErrorPolicy{},
		)
		require.ErrorIs(t, err, resultstream.ErrInvalidated)
		mu.Lock()
		defer mu.Unlock()
		require.Contains(t, authorized, "denied")
	})

	t.Run("denied candidate is not traversed", func(t *testing.T) {
		counting, db := newFixture(t)
		for _, id := range []storage.NodeID{"denied", "allowed"} {
			_, err := db.CreateNode(t.Context(), &storage.Node{ID: id})
			require.NoError(t, err)
		}
		require.NoError(t, db.CreateEdge(t.Context(), &storage.Edge{
			ID:         "denied-allowed",
			StartNode:  "denied",
			EndNode:    "allowed",
			Type:       "A",
			Properties: map[string]any{"validFrom": "2026-01-01", "validTo": "2026-02-01"},
		}))
		service := NewService(counting, 2, nil)
		t.Cleanup(func() { require.NoError(t, service.Close()) })

		options := DefaultSearchOptions()
		options.Limit = 2
		guide, err := ParseGuidedTraversal(map[string]any{
			"type": "A",
			"asOf": "2026-01-03",
		}, options.Limit)
		require.NoError(t, err)
		options.Guided = guide

		request := SearchContinuationRequest{
			Owner:    "alice",
			Database: "nornic",
			Mode:     SearchContinuationRanked,
			N:        2,
			AuthorizeNode: func(node *storage.Node) (bool, error) {
				return node.ID != "denied", nil
			},
		}
		searchQuery := func(context.Context, string, []float32, *SearchOptions) (*SearchResponse, error) {
			return &SearchResponse{
				Results: []SearchResult{
					{ID: "denied", NodeID: "denied", Score: 2},
					{ID: "allowed", NodeID: "allowed", Score: 1},
				},
				SearchMethod:       "test",
				RetrievalExhausted: true,
			}, nil
		}
		_, err = service.SearchTextContinuation(
			context.Background(), "query", options, request,
			nil, nil, searchQuery, ChunkedSearchErrorPolicy{},
		)
		require.ErrorIs(t, err, resultstream.ErrInvalidated)
		require.Equal(t, int32(0), counting.expansions.Load())
	})

	t.Run("authorization error precedes candidate traversal", func(t *testing.T) {
		counting, db := newFixture(t)
		for _, id := range []storage.NodeID{"denied", "allowed"} {
			_, err := db.CreateNode(t.Context(), &storage.Node{ID: id})
			require.NoError(t, err)
		}
		require.NoError(t, db.CreateEdge(t.Context(), &storage.Edge{
			ID:         "denied-allowed",
			StartNode:  "denied",
			EndNode:    "allowed",
			Type:       "A",
			Properties: map[string]any{"validFrom": "2026-01-01", "validTo": "2026-02-01"},
		}))
		service := NewService(counting, 2, nil)
		t.Cleanup(func() { require.NoError(t, service.Close()) })

		options := DefaultSearchOptions()
		options.Limit = 2
		guide, err := ParseGuidedTraversal(map[string]any{
			"type": "A",
			"asOf": "2026-01-03",
		}, options.Limit)
		require.NoError(t, err)
		options.Guided = guide

		request := SearchContinuationRequest{
			Owner:    "alice",
			Database: "nornic",
			Mode:     SearchContinuationRanked,
			N:        2,
			AuthorizeNode: func(node *storage.Node) (bool, error) {
				if node.ID == "denied" {
					return false, errors.New("authorization backend unavailable")
				}
				return true, nil
			},
		}
		searchQuery := func(context.Context, string, []float32, *SearchOptions) (*SearchResponse, error) {
			return &SearchResponse{
				Results: []SearchResult{
					{ID: "denied", NodeID: "denied", Score: 2},
					{ID: "allowed", NodeID: "allowed", Score: 1},
				},
				SearchMethod:       "test",
				RetrievalExhausted: true,
			}, nil
		}
		_, err = service.SearchTextContinuation(
			context.Background(), "query", options, request,
			nil, nil, searchQuery, ChunkedSearchErrorPolicy{},
		)
		require.ErrorContains(t, err, "authorization backend unavailable")
		require.Equal(t, int32(0), counting.expansions.Load())
	})
}

func TestSearchTextContinuationGuidedAuthorizesStartAndBridges(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	for _, tc := range []struct {
		name       string
		denied     storage.NodeID
		expansions int32
	}{
		{name: "start", denied: "start", expansions: 0},
		{name: "bridge", denied: "bridge", expansions: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			db := storage.NewNamespacedEngine(base, "nornic")
			for _, id := range []storage.NodeID{"start", "bridge", "target", "other"} {
				_, err := db.CreateNode(t.Context(), &storage.Node{ID: id})
				require.NoError(t, err)
			}
			for _, edge := range []*storage.Edge{
				{ID: "first", StartNode: "start", EndNode: "bridge", Type: "A"},
				{ID: "second", StartNode: "bridge", EndNode: "target", Type: "A"},
			} {
				require.NoError(t, db.CreateEdge(t.Context(), edge))
			}
			counting := &guidedReadCountingEngine{Engine: db}
			service := NewService(counting, 2, nil)
			t.Cleanup(func() { require.NoError(t, service.Close()) })
			options := DefaultSearchOptions()
			options.Limit = 2
			guide, err := ParseGuidedTraversal(map[string]any{
				"startId": "start", "type": "A", "maxDepth": 2,
			}, options.Limit)
			require.NoError(t, err)
			options.Guided = guide
			request := SearchContinuationRequest{
				Owner: "alice", Database: "nornic", Mode: SearchContinuationRanked, N: 2,
				AuthorizeNode: func(node *storage.Node) (bool, error) {
					return node.ID != tc.denied, nil
				},
			}
			searchQuery := func(context.Context, string, []float32, *SearchOptions) (*SearchResponse, error) {
				return &SearchResponse{Results: []SearchResult{
					{ID: "target", NodeID: "target", Score: 2},
					{ID: "other", NodeID: "other", Score: 1},
				}, SearchMethod: "test", RetrievalExhausted: true}, nil
			}
			_, err = service.SearchTextContinuation(t.Context(), "query", options, request,
				nil, nil, searchQuery, ChunkedSearchErrorPolicy{})
			require.ErrorIs(t, err, resultstream.ErrInvalidated)
			require.Equal(t, tc.expansions, counting.expansions.Load())
		})
	}
}
