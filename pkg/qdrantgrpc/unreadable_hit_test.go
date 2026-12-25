package qdrantgrpc

import (
	"context"
	"errors"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// unreadablePoint is a collection store whose first point answers with err.
type unreadablePoint struct {
	CollectionStore
	err error
}

func (c *unreadablePoint) Open(ctx context.Context, name string) (storage.Engine, *CollectionMeta, error) {
	engine, meta, err := c.CollectionStore.Open(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	return &unreadablePointEngine{Engine: engine, point: c}, meta, nil
}

type unreadablePointEngine struct {
	storage.Engine
	point *unreadablePoint
}

func (e *unreadablePointEngine) GetInnerEngine() storage.Engine { return e.Engine }

func (e *unreadablePointEngine) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if e.point.err != nil && id == "qdrant:point:1" {
		return nil, e.point.err
	}
	return e.Engine.GetNode(ctx, id)
}

// A search that cannot read the payload of a point it found fails. It does not
// return the point without the payload. A point that is gone has none.
func TestSearchFailsWhenAPointCannotBeRead(t *testing.T) {
	ctx := t.Context()
	base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	databases, err := multidb.NewDatabaseManager(ctx, base, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = databases.Close() })
	stored, err := NewDatabaseCollectionStore(databases, nil)
	require.NoError(t, err)
	require.NoError(t, stored.Create(ctx, "points", 2, qpb.Distance_Cosine))
	engine, _, err := stored.Open(ctx, "points")
	require.NoError(t, err)
	for id, vector := range map[storage.NodeID][]float32{"qdrant:point:1": {1, 0}, "qdrant:point:2": {1, 1}} {
		_, err := engine.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{QdrantPointLabel}, Properties: map[string]any{"name": "value"}, NamedEmbeddings: map[string][]float32{"default": vector}})
		require.NoError(t, err)
	}
	collections := &unreadablePoint{CollectionStore: stored}
	service := NewPointsService(DefaultConfig(), collections, sharedSearchProvider(), nil)
	search := func() (*qpb.SearchResponse, error) {
		return service.Search(ctx, &qpb.SearchPoints{CollectionName: "points", Vector: []float32{1, 0}, Limit: 2,
			WithPayload: &qpb.WithPayloadSelector{SelectorOptions: &qpb.WithPayloadSelector_Enable{Enable: true}}})
	}
	found, err := search()
	require.NoError(t, err)
	require.Len(t, found.Result, 2)
	require.Contains(t, found.Result[0].Payload, "name")

	collections.err = errors.New("the store cannot be read")
	found, err = search()
	require.Equal(t, codes.Internal, status.Code(err))
	require.Nil(t, found)

	collections.err = storage.ErrNotFound
	found, err = search()
	require.NoError(t, err)
	require.Len(t, found.Result, 2)
	require.Empty(t, found.Result[0].Payload)

	collections.err = nil
	found, err = search()
	require.NoError(t, err)
	require.Contains(t, found.Result[0].Payload, "name")
}
