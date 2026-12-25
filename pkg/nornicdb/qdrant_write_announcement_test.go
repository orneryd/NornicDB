package nornicdb

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/qdrantgrpc"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
)

// storedPoints calls stored after each point that a request has updated, before the
// request goes on.
type storedPoints struct {
	qdrantgrpc.CollectionStore
	updates atomic.Int64
	stored  func(updates int64)
}

type storedPointsEngine struct {
	storage.Engine
	points *storedPoints
}

func (p *storedPoints) Open(ctx context.Context, name string) (storage.Engine, *qdrantgrpc.CollectionMeta, error) {
	engine, meta, err := p.CollectionStore.Open(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	return storedPointsEngine{engine, p}, meta, nil
}

func (e storedPointsEngine) UpdateNode(ctx context.Context, request storage.NodeUpdateRequest) error {
	err := e.Engine.UpdateNode(ctx, request)
	if stored := e.points.stored; err == nil && stored != nil {
		stored(e.points.updates.Add(1))
	}
	return err
}

// A batch of points is stored before its request brings the first one into the
// index. A search in that moment has each point in one state: the new payload never
// comes with the score of the old vector, nor the other way round.
func TestQdrantBatchIsAnnouncedWhenItIsStored(t *testing.T) {
	const count = 400
	for _, where := range []string{"memory", "disk"} {
		t.Run(where, func(t *testing.T) {
			config := shutdownRefreshConfig(t.TempDir())
			config.Database.PersistSearchIndexes = where == "disk"
			config.Memory.EmbeddingDimensions = 2
			db, err := Open(config.Database.DataDir, config)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), nil)
			require.NoError(t, err)
			collections, err := qdrantgrpc.NewDatabaseCollectionStore(manager, nil)
			require.NoError(t, err)
			require.NoError(t, collections.Create(t.Context(), "points", 2, qpb.Distance_Cosine))
			store, _, err := collections.Open(t.Context(), "points")
			require.NoError(t, err)
			svc, err := db.EnsureSearchIndexes(t.Context(), "points", store, SearchIndexBuildWait)
			require.NoError(t, err)

			watched := &storedPoints{CollectionStore: collections}
			service := qdrantgrpc.NewPointsService(qdrantgrpc.DefaultConfig(), watched, db.GetOrCreateSearchService, nil)
			upsert := func(state string, vector []float32) {
				points := make([]*qpb.PointStruct, count)
				for i := range points {
					points[i] = &qpb.PointStruct{Id: qpb.NewIDNum(uint64(i + 1)), Vectors: qpb.NewVectorsDense(vector), Payload: qpb.NewValueMap(map[string]any{"state": state})}
				}
				_, err := service.Upsert(t.Context(), &qpb.UpsertPoints{CollectionName: "points", Points: points, Wait: qpb.PtrOf(true)})
				require.NoError(t, err)
			}
			// search returns how many points of the state it finds, and how many of
			// them with another score than that of the state's vector.
			search := func(state string, score float64) (found, mixed int) {
				answer, err := service.Search(t.Context(), &qpb.SearchPoints{CollectionName: "points", Vector: []float32{1, 0}, Limit: count,
					Params: &qpb.SearchParams{Exact: qpb.PtrOf(true)}, Filter: &qpb.Filter{Must: []*qpb.Condition{qpb.NewMatch("state", state)}}})
				require.NoError(t, err)
				for _, point := range answer.Result {
					if diff := float64(point.Score) - score; diff > 1e-6 || diff < -1e-6 {
						mixed++
					}
				}
				return len(answer.Result), mixed
			}
			upsert("old", []float32{1, 0})
			waitDBWorkIdle(t, db)
			require.Equal(t, count, svc.EmbeddingCount())
			found, mixed := search("old", 1)
			require.Equal(t, count, found)
			require.Zero(t, mixed)

			searched := false
			watched.stored = func(updates int64) {
				if updates != count {
					return
				}
				searched = true
				found, mixed := search("new", 0.6)
				require.Zero(t, mixed, "new payload with the score of the old vector")
				require.Equal(t, count, found, "stored, but not found")
				found, _ = search("old", 1)
				require.Zero(t, found)
			}
			upsert("new", []float32{0.6, 0.8})
			require.True(t, searched)
			watched.stored = nil
			waitDBWorkIdle(t, db)
			found, mixed = search("new", 0.6)
			require.Equal(t, count, found)
			require.Zero(t, mixed)
			require.Equal(t, count, svc.EmbeddingCount())
		})
	}
}
