package qdrantgrpc

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
)

// nodeReadCounter counts the reads of whole nodes by ID.
type nodeReadCounter struct {
	storage.Engine
	reads *atomic.Int64
}

func (c nodeReadCounter) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	c.reads.Add(1)
	return c.Engine.GetNode(ctx, id)
}

type countingCollections struct {
	CollectionStore
	reads atomic.Int64
}

func (c *countingCollections) Open(ctx context.Context, name string) (storage.Engine, *CollectionMeta, error) {
	engine, meta, err := c.CollectionStore.Open(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	return nodeReadCounter{Engine: engine, reads: &c.reads}, meta, nil
}

// A search reads the node of a hit only when the request asks for something of it.
// The official client sends both selectors with every request, also to say no.
func TestSearchReadsNodesOnlyForAWantedPayloadOrVector(t *testing.T) {
	ctx := t.Context()
	be, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	defer be.Close()
	dbm, err := multidb.NewDatabaseManager(ctx, be, nil)
	require.NoError(t, err)
	stored, err := NewDatabaseCollectionStore(dbm, nil)
	require.NoError(t, err)
	collections := &countingCollections{CollectionStore: stored}
	require.NoError(t, collections.Create(ctx, "c", 2, qpb.Distance_Cosine))
	engine, _, err := stored.Open(ctx, "c")
	require.NoError(t, err)
	for i := range 4 {
		_, err = engine.CreateNode(ctx, &storage.Node{ID: storage.NodeID(fmt.Sprintf("qdrant:point:%d", i+1)), Labels: []string{QdrantPointLabel},
			Properties: map[string]any{"a": "x", "b": "y"}, NamedEmbeddings: map[string][]float32{"default": {1, float32(i)}}})
		require.NoError(t, err)
	}
	service := NewPointsService(DefaultConfig(), collections, sharedSearchProvider(), nil)
	count := func(call func() ([]*qpb.ScoredPoint, error)) ([]*qpb.ScoredPoint, int64) {
		t.Helper()
		_, err := call() // builds the index
		require.NoError(t, err)
		collections.reads.Store(0)
		hits, err := call()
		require.NoError(t, err)
		return hits, collections.reads.Load()
	}

	yes, no := qpb.NewWithPayload(true), qpb.NewWithPayload(false)
	noVectors := qpb.NewWithVectors(false)
	for name, test := range map[string]struct {
		payload *qpb.WithPayloadSelector
		vectors *qpb.WithVectorsSelector
		reads   int64
		fields  []string // nil: no payload
		vector  bool
	}{
		"both unset":           {},
		"both false":           {payload: no, vectors: noVectors},
		"payload false":        {payload: no},
		"payload true":         {payload: yes, vectors: noVectors, reads: 4, fields: []string{"a", "b"}},
		"payload include":      {payload: qpb.NewWithPayloadInclude("a"), reads: 4, fields: []string{"a"}},
		"payload include none": {payload: qpb.NewWithPayloadInclude(), reads: 4, fields: []string{"a", "b"}},
		"payload exclude":      {payload: qpb.NewWithPayloadExclude("a"), reads: 4, fields: []string{"b"}},
		"payload exclude none": {payload: qpb.NewWithPayloadExclude(), reads: 4, fields: []string{"a", "b"}},
		"selector without one": {payload: &qpb.WithPayloadSelector{}, reads: 4, fields: []string{"a", "b"}},
		"vectors only":         {payload: no, vectors: qpb.NewWithVectors(true), reads: 4, vector: true},
	} {
		first := func(results [][]*qpb.ScoredPoint, err error) ([]*qpb.ScoredPoint, error) {
			if err != nil {
				return nil, err
			}
			return results[0], nil
		}
		batches := func(batch []*qpb.BatchResult) (out [][]*qpb.ScoredPoint) {
			for _, result := range batch {
				out = append(out, result.Result)
			}
			return out
		}
		one, using := []float32{1, 0}, "default"
		searchRequest := &qpb.SearchPoints{CollectionName: "c", Vector: one, Limit: 10, WithPayload: test.payload, WithVectors: test.vectors}
		queryRequest := &qpb.QueryPoints{CollectionName: "c", Query: qpb.NewQueryDense(one), Limit: qpb.PtrOf(uint64(10)), Using: &using, WithPayload: test.payload, WithVectors: test.vectors}
		recommendRequest := &qpb.RecommendPoints{CollectionName: "c", PositiveVectors: []*qpb.Vector{qpb.NewVectorDense(one)}, Limit: 10, WithPayload: test.payload, WithVectors: test.vectors}
		for call, run := range map[string]func() ([]*qpb.ScoredPoint, error){
			"Search": func() ([]*qpb.ScoredPoint, error) {
				resp, err := service.Search(ctx, searchRequest)
				return resp.GetResult(), err
			},
			"SearchBatch": func() ([]*qpb.ScoredPoint, error) {
				resp, err := service.SearchBatch(ctx, &qpb.SearchBatchPoints{CollectionName: "c", SearchPoints: []*qpb.SearchPoints{searchRequest}})
				return first(batches(resp.GetResult()), err)
			},
			"Query": func() ([]*qpb.ScoredPoint, error) {
				resp, err := service.Query(ctx, queryRequest)
				return resp.GetResult(), err
			},
			"QueryBatch": func() ([]*qpb.ScoredPoint, error) {
				resp, err := service.QueryBatch(ctx, &qpb.QueryBatchPoints{CollectionName: "c", QueryPoints: []*qpb.QueryPoints{queryRequest}})
				return first(batches(resp.GetResult()), err)
			},
			"Recommend": func() ([]*qpb.ScoredPoint, error) {
				resp, err := service.Recommend(ctx, recommendRequest)
				return resp.GetResult(), err
			},
			"RecommendBatch": func() ([]*qpb.ScoredPoint, error) {
				resp, err := service.RecommendBatch(ctx, &qpb.RecommendBatchPoints{CollectionName: "c", RecommendPoints: []*qpb.RecommendPoints{recommendRequest}})
				return first(batches(resp.GetResult()), err)
			},
		} {
			t.Run(name+"/"+call, func(t *testing.T) {
				hits, reads := count(run)
				require.Len(t, hits, 4)
				require.Equal(t, test.reads, reads)
				for _, hit := range hits {
					require.NotZero(t, hit.Score)
					require.Equal(t, test.vector, hit.Vectors != nil)
					require.Len(t, hit.Payload, len(test.fields))
					for _, field := range test.fields {
						require.Contains(t, hit.Payload, field)
					}
				}
			})
		}
		t.Run(name+"/Scroll and Get", func(t *testing.T) {
			// Without a selector these two return the whole payload.
			fields := test.fields
			if test.payload == nil {
				fields = []string{"a", "b"}
			}
			scrolled, err := service.Scroll(ctx, &qpb.ScrollPoints{CollectionName: "c", WithPayload: test.payload, WithVectors: test.vectors})
			require.NoError(t, err)
			got, err := service.Get(ctx, &qpb.GetPoints{CollectionName: "c", Ids: []*qpb.PointId{qpb.NewIDNum(1)}, WithPayload: test.payload, WithVectors: test.vectors})
			require.NoError(t, err)
			require.Len(t, scrolled.Result, 4)
			require.Len(t, got.Result, 1)
			for _, point := range append(scrolled.Result, got.Result...) {
				require.Len(t, point.Payload, len(fields))
				for _, field := range fields {
					require.Contains(t, point.Payload, field)
				}
				require.Equal(t, test.vector, point.Vectors != nil)
			}
		})
	}
}

// A hit whose node is gone by the time the answer is built has its ID and score,
// whether the request says no to the payload or says nothing.
func TestSearchHitWithoutANodeIsTheSameForUnsetAndFalse(t *testing.T) {
	ctx := t.Context()
	be, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	defer be.Close()
	dbm, err := multidb.NewDatabaseManager(ctx, be, nil)
	require.NoError(t, err)
	collections, err := NewDatabaseCollectionStore(dbm, nil)
	require.NoError(t, err)
	require.NoError(t, collections.Create(ctx, "c", 2, qpb.Distance_Cosine))
	engine, _, err := collections.Open(ctx, "c")
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &storage.Node{ID: "qdrant:point:1", Labels: []string{QdrantPointLabel}, NamedEmbeddings: map[string][]float32{"default": {1, 0}}})
	require.NoError(t, err)
	service := NewPointsService(DefaultConfig(), collections, sharedSearchProvider(), nil)
	request := &qpb.SearchPoints{CollectionName: "c", Vector: []float32{1, 0}, Limit: 1}
	_, err = service.Search(ctx, request)
	require.NoError(t, err)
	require.NoError(t, engine.DeleteNode(ctx, "qdrant:point:1")) // the index does not know yet
	unset, err := service.Search(ctx, request)
	require.NoError(t, err)
	require.Len(t, unset.Result, 1)
	request.WithPayload, request.WithVectors = qpb.NewWithPayload(false), qpb.NewWithVectors(false)
	refused, err := service.Search(ctx, request)
	require.NoError(t, err)
	require.Len(t, refused.Result, 1)
	require.Equal(t, unset.Result[0].String(), refused.Result[0].String())
}
