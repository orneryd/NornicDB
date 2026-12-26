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

// batchReadCounter counts a read of many nodes as one. gone is a node that it does not find.
type batchReadCounter struct {
	nodeReadCounter
	gone storage.NodeID
}

func (c batchReadCounter) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	c.reads.Add(1)
	return c.Engine.(storage.NodeSelectionReader).ReadNodeSelection(ctx, selection, func(position int, node *storage.Node) error {
		if selection.IDs[position] == c.gone {
			return nil
		}
		return visit(position, node)
	})
}

type countingCollections struct {
	CollectionStore
	single bool // the store reads nodes one by one only
	gone   storage.NodeID
	reads  atomic.Int64
}

func (c *countingCollections) Open(ctx context.Context, name string) (storage.Engine, *CollectionMeta, error) {
	engine, meta, err := c.CollectionStore.Open(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	counter := nodeReadCounter{Engine: engine, reads: &c.reads}
	if c.single {
		return counter, meta, nil
	}
	return batchReadCounter{counter, c.gone}, meta, nil
}

// A search reads the node of a hit only when the request asks for something of it.
// The official client sends both selectors with every request, also to say no. The nodes
// of all hits are read together when only their payload is wanted.
func TestSearchReadsNodesOnlyForAWantedPayloadOrVector(t *testing.T) {
	for name, single := range map[string]bool{"together": false, "one by one": true} {
		t.Run(name, func(t *testing.T) { testSearchReadsNodesOnlyForAWantedPayloadOrVector(t, single) })
	}
}

func testSearchReadsNodesOnlyForAWantedPayloadOrVector(t *testing.T, single bool) {
	ctx := t.Context()
	be, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	defer be.Close()
	dbm, err := multidb.NewDatabaseManager(ctx, be, nil)
	require.NoError(t, err)
	stored, err := NewDatabaseCollectionStore(dbm, nil)
	require.NoError(t, err)
	collections := &countingCollections{CollectionStore: stored, single: single}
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
				want := test.reads
				if want > 0 && !single && !test.vector {
					want = 1
				}
				require.Equal(t, want, reads)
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

// A hit that the read of many does not find is gone. It is not asked for again by itself,
// which could find a newer node than the others were read with.
func TestSearchReadsAHitThatIsGoneOnce(t *testing.T) {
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
	for i := range 3 {
		_, err = engine.CreateNode(ctx, &storage.Node{ID: storage.NodeID(fmt.Sprintf("qdrant:point:%d", i+1)), Labels: []string{QdrantPointLabel},
			Properties: map[string]any{"a": "x"}, NamedEmbeddings: map[string][]float32{"default": {1, float32(i)}}})
		require.NoError(t, err)
	}
	service := NewPointsService(DefaultConfig(), collections, sharedSearchProvider(), nil)
	request := &qpb.SearchPoints{CollectionName: "c", Vector: []float32{1, 0}, Limit: 10, WithPayload: qpb.NewWithPayload(true)}
	_, err = service.Search(ctx, request) // builds the index
	require.NoError(t, err)
	collections.gone = "qdrant:point:2"
	collections.reads.Store(0)
	found, err := service.Search(ctx, request)
	require.NoError(t, err)
	require.Len(t, found.Result, 3)
	for _, point := range found.Result {
		require.Equal(t, point.Id.GetNum() == 2, len(point.Payload) == 0, "%s", point)
	}
	require.EqualValues(t, 1, collections.reads.Load())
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

// A threshold below zero is one. Without a threshold, and with 0, nothing changes.
func TestSearchThresholdBelowZero(t *testing.T) {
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
	for i, vec := range [][]float32{{1, 0}, {0, 1}, {-1, 0}} { // the cosines are 1, 0 and -1
		_, err = engine.CreateNode(ctx, &storage.Node{ID: storage.NodeID(fmt.Sprintf("qdrant:point:%d", i+1)), Labels: []string{QdrantPointLabel}, NamedEmbeddings: map[string][]float32{"default": vec}})
		require.NoError(t, err)
	}
	service := NewPointsService(DefaultConfig(), collections, sharedSearchProvider(), nil)
	for _, exact := range []bool{true, false} {
		for _, test := range []struct {
			threshold *float32
			hits      int
		}{{nil, 3}, {qpb.PtrOf(float32(0)), 2}, {qpb.PtrOf(float32(-0.5)), 2}, {qpb.PtrOf(float32(-1)), 3}, {qpb.PtrOf(float32(0.5)), 1}} {
			found, err := service.Search(ctx, &qpb.SearchPoints{CollectionName: "c", Vector: []float32{1, 0}, Limit: 10, ScoreThreshold: test.threshold, Params: &qpb.SearchParams{Exact: qpb.PtrOf(exact)}})
			require.NoError(t, err)
			require.Len(t, found.Result, test.hits, "exact %v, threshold %v", exact, test.threshold)
		}
	}
}

// writeBetween runs write once, after the first update that a request stores.
type writeBetween struct {
	CollectionStore
	write func()
}

type writeBetweenEngine struct {
	storage.Engine
	between *writeBetween
}

func (w *writeBetween) Open(ctx context.Context, name string) (storage.Engine, *CollectionMeta, error) {
	engine, meta, err := w.CollectionStore.Open(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	return writeBetweenEngine{engine, w}, meta, nil
}

func (e writeBetweenEngine) UpdateNode(ctx context.Context, request storage.NodeUpdateRequest) error {
	err := e.Engine.UpdateNode(ctx, request)
	if write := e.between.write; err == nil && write != nil {
		e.between.write = nil
		write()
	}
	return err
}

// A service without a database behind it gets no storage events. A search in the
// middle of a batch still returns each point in one state: score, filter, payload
// and vector.
func TestSearchInTheMiddleOfABatchWithoutEvents(t *testing.T) {
	ctx := t.Context()
	be, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	defer be.Close()
	dbm, err := multidb.NewDatabaseManager(ctx, be, nil)
	require.NoError(t, err)
	stored, err := NewDatabaseCollectionStore(dbm, nil)
	require.NoError(t, err)
	collections := &writeBetween{CollectionStore: stored}
	require.NoError(t, collections.Create(ctx, "c", 2, qpb.Distance_Cosine))
	service := NewPointsService(DefaultConfig(), collections, sharedSearchProvider(), nil)
	upsert := func(kind string, vector ...float32) {
		var points []*qpb.PointStruct
		for id := range uint64(2) {
			points = append(points, &qpb.PointStruct{Id: qpb.NewIDNum(id + 1), Vectors: qpb.NewVectorsDense(vector), Payload: qpb.NewValueMap(map[string]any{"kind": kind})})
		}
		_, err := service.Upsert(ctx, &qpb.UpsertPoints{CollectionName: "c", Points: points})
		require.NoError(t, err)
	}
	search := func(filter string, threshold float32) []*qpb.ScoredPoint {
		request := &qpb.SearchPoints{CollectionName: "c", Vector: []float32{1, 0}, Limit: 10, ScoreThreshold: &threshold, Params: &qpb.SearchParams{Exact: qpb.PtrOf(true)},
			WithPayload: qpb.NewWithPayload(true), WithVectors: qpb.NewWithVectors(true)}
		if filter != "" {
			request.Filter = &qpb.Filter{Must: []*qpb.Condition{qpb.NewMatch("kind", filter)}}
		}
		found, err := service.Search(ctx, request)
		require.NoError(t, err)
		for _, point := range found.Result {
			want := map[string]float32{"old": 1, "new": 0}[point.Payload["kind"].GetStringValue()]
			require.InDelta(t, want, point.Score, 1e-6, "payload and score")
			require.InDelta(t, want, point.Vectors.GetVector().GetDense().GetData()[0], 1e-6, "vector and score")
		}
		return found.Result
	}
	upsert("old", 1, 0)
	require.Len(t, search("old", 0.5), 2)
	searched := false
	collections.write = func() { // the first point is stored, the second is not, neither is announced
		searched = true
		require.Empty(t, search("new", 0.5))
		require.Len(t, search("new", 0), 1)
		require.Len(t, search("old", 0.5), 1)
		require.Len(t, search("", 0), 2)
	}
	upsert("new", 0, 1)
	require.True(t, searched)
	require.Len(t, search("new", 0), 2)
}

// A page of a search reads the nodes of the page, not those in front of it.
func TestSearchPageReadsItsOwnNodes(t *testing.T) {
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
	for i := range 40 {
		_, err = engine.CreateNode(ctx, &storage.Node{ID: storage.NodeID(fmt.Sprintf("qdrant:point:%d", i+1)), Labels: []string{QdrantPointLabel},
			Properties: map[string]any{"n": int64(i + 1)}, NamedEmbeddings: map[string][]float32{"default": {1, float32(i)}}})
		require.NoError(t, err)
	}
	service := NewPointsService(DefaultConfig(), collections, sharedSearchProvider(), nil)
	for _, exact := range []bool{true, false} {
		search := func(offset uint64) []*qpb.ScoredPoint {
			found, err := service.Search(ctx, &qpb.SearchPoints{CollectionName: "c", Vector: []float32{1, 0}, Limit: 2, Offset: &offset,
				WithPayload: qpb.NewWithPayload(true), Params: &qpb.SearchParams{Exact: &exact}})
			require.NoError(t, err)
			return found.Result
		}
		search(0) // builds the index
		for offset, want := range map[uint64][]int64{0: {1, 2}, 30: {31, 32}, 39: {40}, 40: nil, 1000: nil} {
			collections.reads.Store(0)
			found := search(offset)
			require.Len(t, found, len(want))
			for i, point := range found {
				require.Equal(t, want[i], point.Payload["n"].GetIntegerValue())
			}
			reads := len(want)
			if !exact {
				reads = min(reads, 1) // together
			}
			require.EqualValues(t, reads, collections.reads.Load(), "exact %v, offset %d", exact, offset)
		}
	}
}
