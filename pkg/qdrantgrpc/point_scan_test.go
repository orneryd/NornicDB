package qdrantgrpc

import (
	"context"
	"errors"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
)

// The label is a hint. Include a non-point and return unsorted IDs as a
// pending write overlay can do. A late error must never yield a partial reply.
type pointScanFixture struct {
	storage.Engine
	opts    storage.StreamNodesOptions
	failure error
}

func (s *pointScanFixture) GetNodesByLabel(context.Context, string) ([]*storage.Node, error) {
	return nil, errors.New("materialized the collection")
}
func (s *pointScanFixture) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	s.opts = opts
	for _, i := range []uint64{6, 4, 1, 3, 5, 2, 0} {
		label := QdrantPointLabel
		if i == 0 {
			label = "Other"
		}
		node := &storage.Node{ID: pointIDToNodeID(qpb.NewIDNum(i)), Labels: []string{label}, Properties: map[string]any{"name": "doc"}}
		if opts.WithEmbeddings {
			node.NamedEmbeddings = map[string][]float32{"default": {1, 2}}
		}
		if err := visit(node); err != nil {
			return err
		}
	}
	return s.failure
}

func TestPointScanMemory(t *testing.T) {
	ctx := context.Background()
	engine := &pointScanFixture{}
	svc := NewPointsService(DefaultConfig(), &fakeCollectionStore{engine: engine, meta: &CollectionMeta{Name: "docs", Dimensions: 2}}, nil, nil)
	t.Run("count", func(t *testing.T) {
		resp, err := svc.Count(ctx, &qpb.CountPoints{CollectionName: "docs"})
		require.NoError(t, err)
		require.EqualValues(t, 6, resp.Result.Count)
		require.Equal(t, QdrantPointLabel, engine.opts.Label)
		require.True(t, engine.opts.ApplyDecayFilter)
		require.True(t, engine.opts.StripEmbeddings)
		require.Equal(t, []string{}, engine.opts.Projection)
	})
	t.Run("scroll", func(t *testing.T) {
		limit := uint32(2)
		for _, tc := range []struct{ offset, first, next uint64 }{{0, 1, 2}, {2, 3, 4}, {4, 5, 0}, {77, 1, 2}} {
			req := &qpb.ScrollPoints{CollectionName: "docs", Limit: &limit, WithVectors: qpb.NewWithVectors(true)}
			if tc.offset > 0 {
				req.Offset = qpb.NewIDNum(tc.offset)
			}
			resp, err := svc.Scroll(ctx, req)
			require.NoError(t, err)
			require.Len(t, resp.Result, 2)
			require.Equal(t, tc.first, resp.Result[0].Id.GetNum())
			require.Equal(t, tc.first+1, resp.Result[1].Id.GetNum())
			require.Equal(t, tc.next, resp.NextPageOffset.GetNum())
			require.NotNil(t, resp.Result[0].Vectors)
			require.Equal(t, "doc", resp.Result[0].Payload["name"].GetStringValue())
		}
	})
	t.Run("late failure", func(t *testing.T) {
		engine.failure = errors.New("late failure")
		r, err := svc.Count(ctx, &qpb.CountPoints{CollectionName: "docs"})
		require.ErrorContains(t, err, "late failure")
		require.Nil(t, r)
		page, err := svc.Scroll(ctx, &qpb.ScrollPoints{CollectionName: "docs"})
		require.ErrorContains(t, err, "late failure")
		require.Nil(t, page)
	})
}

func TestPointScanBadgerVisibility(t *testing.T) {
	ctx := context.Background()
	db, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	a, b := storage.NewNamespacedEngine(db, "alpha"), storage.NewNamespacedEngine(db, "beta")
	for i := uint64(1); i <= 8; i++ {
		ns := a
		if i == 8 {
			ns = b
		}
		_, err := ns.CreateNode(ctx, &storage.Node{ID: pointIDToNodeID(qpb.NewIDNum(i)), Labels: []string{QdrantPointLabel}, Properties: map[string]any{"kind": "doc", "number": int64(i)}, NamedEmbeddings: map[string][]float32{"default": {1, 2}}})
		require.NoError(t, err)
	}
	count, err := countPoints(ctx, a, nil)
	require.NoError(t, err)
	require.EqualValues(t, 7, count)
	count, err = countPoints(ctx, b, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.NoError(t, a.SetManualSuppression(ctx, storage.StoredEntityNodeKind, string(pointIDToNodeID(qpb.NewIDNum(3))), true))
	count, err = countPoints(ctx, a, nil)
	require.NoError(t, err)
	require.EqualValues(t, 6, count)
	filter := &qpb.Filter{Must: []*qpb.Condition{qpb.NewFilterAsCondition(&qpb.Filter{Should: []*qpb.Condition{qpb.NewMatch("kind", "doc")}})}}
	count, err = countPoints(ctx, a, filter)
	require.NoError(t, err)
	require.EqualValues(t, 6, count)
	req := &qpb.ScrollPoints{Filter: filter, Offset: qpb.NewIDNum(2), WithPayload: qpb.NewWithPayloadInclude("number")}
	page, more, err := scrollPage(ctx, a, req, 2, false)
	require.NoError(t, err)
	require.True(t, more)
	require.Len(t, page, 2)
	require.Equal(t, pointIDToNodeID(qpb.NewIDNum(4)), page[0].ID)
	require.EqualValues(t, 5, page[1].Properties["number"])
	require.Empty(t, page[0].NamedEmbeddings)
	full, err := a.GetNode(ctx, page[0].ID)
	require.NoError(t, err)
	require.Equal(t, []float32{1, 2}, full.NamedEmbeddings["default"])
}
