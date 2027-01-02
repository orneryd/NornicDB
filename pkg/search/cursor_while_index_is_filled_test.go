package search

import (
	"context"
	"fmt"
	"sync"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// slowEdges stops the reading of the relationships behind the first ones.
type slowEdges struct {
	storage.Engine
	first            int
	reached, release chan struct{}
}

func (e *slowEdges) StreamNodes(ctx context.Context, visit func(*storage.Node) error) error {
	return storage.StreamNodesWithFallback(ctx, e.Engine, 0, visit)
}

func (e *slowEdges) StreamNodeChunks(ctx context.Context, _ int, visit func([]*storage.Node) error) error {
	return e.StreamNodes(ctx, func(node *storage.Node) error { return visit([]*storage.Node{node}) })
}

func (e *slowEdges) StreamEdges(ctx context.Context, visit func(*storage.Edge) error) error {
	read := 0
	return storage.StreamEdgesWithFallback(ctx, e.Engine, 0, func(edge *storage.Edge) error {
		if read == e.first {
			close(e.reached)
			<-e.release
		}
		read++
		return visit(edge)
	})
}

// The index of the relationships is still being filled when a cursor begins. Its search waits
// for it, and the index that has answered decides whether there is more.
func TestCursorThatBeginsWhileItsIndexIsFilled(t *testing.T) {
	const relationships, page = 50, 10
	for _, first := range []int{0, 5} {
		t.Run(fmt.Sprintf("%d of %d", first, relationships), func(t *testing.T) {
			store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			_, err := store.CreateNode(t.Context(), &storage.Node{ID: "nornic:n", Labels: []string{"Article"}})
			require.NoError(t, err)
			for index := range relationships {
				require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("nornic:r%d", index)), Type: "CITES", StartNode: "nornic:n", EndNode: "nornic:n", Properties: map[string]any{"reason": "common"}}))
			}
			engine := &slowEdges{Engine: store, first: first, reached: make(chan struct{}), release: make(chan struct{})}
			service := NewService(engine, 2, nil)
			t.Cleanup(func() { require.NoError(t, service.Close()) })
			service.EnableRelationshipSearch(nil)
			service.StartRelationshipIndex()
			<-engine.reached
			release := sync.OnceFunc(func() { close(engine.release) })
			defer release()
			search := func(ctx context.Context, query string, embedding []float32, step *SearchOptions) (*SearchResponse, error) {
				release() // the cursor has planned its first step
				return service.Search(ctx, query, embedding, step)
			}
			opts := hitReadOptions(func(o *SearchOptions) { o.Relationships, o.Limit = true, page })
			delivered := 0
			for request := (SearchContinuationRequest{Owner: "reader", N: page}); ; {
				result, err := service.SearchTextContinuation(t.Context(), "common", opts, request, nil, nil, search, ChunkedSearchErrorPolicy{})
				require.NoError(t, err)
				if delivered += len(result.Results); !result.HasMore {
					break
				}
				request.QID = result.QID
			}
			require.Equal(t, relationships, delivered)
		})
	}
}
