package nornicdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/qdrantgrpc"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
)

// lateReport delivers the report of a node's write while the search service reads
// that node to bring it into the index.
type lateReport struct {
	storage.Engine
	report func(id storage.NodeID)
	came   int
}

func (e *lateReport) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if report := e.report; report != nil {
		e.report = nil
		e.came++
		report(id)
	}
	return e.Engine.GetNode(ctx, id)
}

// A write is answered. Its report from storage came while its writer brought it into
// the index. Every search finds it at once, and does not wait for the delayed refresh
// that the report asks for.
func TestAnsweredWriteIsFoundWhenItsReportComesLate(t *testing.T) {
	db, _ := openLateReportDB(t)
	ctx := t.Context()
	open := func(name string) (*lateReport, *search.Service) {
		db.ResetSearchService(name)
		engine := &lateReport{Engine: storage.NewNamespacedEngine(db.GetBaseStorageForManager(), name)}
		svc, err := db.EnsureSearchIndexes(ctx, name, engine, SearchIndexBuildWait)
		require.NoError(t, err)
		db.searchServicesMu.RLock()
		entry := db.searchServices[name]
		db.searchServicesMu.RUnlock()
		entry.pendingFlushMu.Lock()
		entry.pendingFlushDelay = time.Hour // the delayed refresh does not come in this test
		entry.pendingFlushMu.Unlock()
		return engine, svc
	}
	arm := func(engine *lateReport, name string) {
		engine.report = func(id storage.NodeID) { db.queueSearchRefreshEvent(searchNodeWrite, name+":"+string(id)) }
	}
	find := func(svc *search.Service, property, word string) map[string]int {
		found := map[string]int{"words": consumerDBHits(t, svc, word)}
		for kind, exact := range map[string]bool{"cosine": false, "exact": true} {
			least := 0.99
			hits, err := svc.VectorQueryNodes(ctx, []float32{1, 0, 0}, search.VectorQuerySpec{Property: property, Exact: exact, Limit: 1, MinScore: &least, ScoreScale: search.VectorScoreSimilarity})
			require.NoError(t, err)
			found[kind] = len(hits)
		}
		return found
	}
	all := map[string]int{"words": 1, "cosine": 1, "exact": 1}

	t.Run("Cypher", func(t *testing.T) {
		name := db.defaultDatabaseName()
		run := func(query string) {
			t.Helper()
			_, err := db.ExecuteCypher(ctx, query, nil)
			require.NoError(t, err)
		}
		run("CREATE VECTOR INDEX v FOR (n:P) ON (n.e) OPTIONS {indexConfig:{`vector.dimensions`:3,`vector.similarity_function`:'cosine'}}")
		run("CREATE (:P {t:'other', e:[0.0,1.0,0.0]})")
		engine, svc := open(name)
		for i, query := range []string{
			"CREATE (:P {i:1, t:'cypherword0', e:[1.0,0.0,0.0]})",
			"MATCH (n:P {i:1}) SET n.e=[0.0,0.0,1.0], n.t='gone'",
			"MATCH (n:P {i:1}) SET n.e=[1.0,0.0,0.0], n.t='cypherword2'",
		} {
			came := engine.came
			arm(engine, name)
			run(query)
			require.Greater(t, engine.came, came, "the report did not come while the write was brought into the index")
			want := all
			if i == 1 {
				want = map[string]int{"words": 0, "cosine": 0, "exact": 0}
			}
			require.Equal(t, want, find(svc, "e", fmt.Sprintf("cypherword%d", i)), query)
		}
	})

	t.Run("Qdrant", func(t *testing.T) {
		manager, err := multidb.NewDatabaseManager(ctx, db.GetBaseStorageForManager(), nil)
		require.NoError(t, err)
		collections, err := qdrantgrpc.NewDatabaseCollectionStore(manager, nil)
		require.NoError(t, err)
		require.NoError(t, collections.Create(ctx, "points", 3, qpb.Distance_Cosine))
		service := qdrantgrpc.NewPointsService(qdrantgrpc.DefaultConfig(), collections, db.GetOrCreateSearchService, nil)
		upsert := func(id uint64, word string, vector ...float32) {
			t.Helper()
			_, err := service.Upsert(ctx, &qpb.UpsertPoints{CollectionName: "points", Wait: qpb.PtrOf(true), Points: []*qpb.PointStruct{{Id: qpb.NewIDNum(id), Vectors: qpb.NewVectorsDense(vector), Payload: qpb.NewValueMap(map[string]any{"word": word})}}})
			require.NoError(t, err)
		}
		upsert(1, "other", 0, 1, 0)
		engine, svc := open("points")
		for i := range 2 { // a new point, then the same one written again
			if i > 0 {
				upsert(2, "gone", 0, 0, 1)
			}
			came, word := engine.came, fmt.Sprintf("qdrantword%d", i)
			arm(engine, "points")
			upsert(2, word, 1, 0, 0)
			require.Greater(t, engine.came, came, "the report did not come while the point was brought into the index")
			require.Equal(t, all, find(svc, "default", word))
			for _, exact := range []bool{false, true} {
				answer, err := service.Search(ctx, &qpb.SearchPoints{CollectionName: "points", Vector: []float32{1, 0, 0}, Limit: 1, Params: &qpb.SearchParams{Exact: &exact}})
				require.NoError(t, err)
				require.Len(t, answer.Result, 1)
				require.EqualValues(t, 2, answer.Result[0].Id.GetNum(), "exact %t", exact)
			}
		}
	})
}

func openLateReportDB(t *testing.T) (*DB, *Config) {
	t.Helper()
	config := shutdownRefreshConfig(t.TempDir())
	config.Database.PersistSearchIndexes = false
	db, err := Open(config.Database.DataDir, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db, config
}
