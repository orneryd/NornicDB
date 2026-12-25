package nornicdb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// axisModel makes the same vector of every text, on an axis of its own: two vectors
// have the similarity 1 if one model made both, and 0 otherwise.
type axisModel struct {
	staticTestEmbedder
	name  string
	axis  int
	asked atomic.Int64 // relationships
}

func newAxisModel(name string, axis int) *axisModel {
	return &axisModel{staticTestEmbedder: staticTestEmbedder{dims: 8}, name: name, axis: axis}
}

func (m *axisModel) Model() string { return m.name }
func (m *axisModel) ChunkText(text string, _, _ int) ([]string, error) {
	return []string{text}, nil
}
func (m *axisModel) Embed(_ context.Context, text string) ([]float32, error) {
	if strings.Contains(text, "zephyrine") {
		m.asked.Add(1)
	}
	vector := make([]float32, m.dims)
	vector[m.axis] = 1
	return vector, nil
}
func (m *axisModel) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, text := range texts {
		out[i], _ = m.Embed(ctx, text)
	}
	return out, nil
}

// modelWorld is what decides about the model of one database. An event changes it.
type modelWorld struct {
	shared, own *axisModel
	sharedPool  int // a setting of the shared model that no loaded model names itself
	hasOwn      bool
	ownWorks    atomic.Bool
}

func (w *modelWorld) working() *axisModel {
	if w.hasOwn && w.ownWorks.Load() {
		return w.own
	}
	return w.shared
}

func (w *modelWorld) sharedConfig() *embed.Config {
	return &embed.Config{Provider: "ollama", Model: w.shared.name, Dimensions: 8, PoolingType: w.sharedPool}
}

func (w *modelWorld) resolver() func(string) (*embed.Config, error) {
	if !w.hasOwn {
		return nil
	}
	return func(string) (*embed.Config, error) {
		return &embed.Config{Provider: "ollama", Model: w.own.name, Dimensions: 8, APIURL: "http://127.0.0.1:1/own"}, nil
	}
}

func (w *modelWorld) open(t *testing.T, dir string) (*DB, *search.Service) {
	t.Helper()
	config := relationshipTestConfig()
	config.Memory.EmbeddingDimensions = 8
	config.Memory.EmbeddingModel = w.shared.name
	db, err := Open(dir, config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.embedderFactory = func(context.Context, *embed.Config) (embed.Embedder, error) {
		if !w.ownWorks.Load() {
			return nil, errors.New("not reachable")
		}
		return w.own, nil
	}
	db.SetDefaultEmbedConfig(w.sharedConfig())
	db.SetEmbedConfigForDB(w.resolver())
	db.SetEmbedder(w.shared)
	_, err = db.ExecuteCypher(t.Context(), "MERGE (a:Doc {name: 'a'}) MERGE (b:Doc {name: 'b'}) MERGE (a)-[r:CITES]->(b) ON CREATE SET r.reason = 'zephyrine bridge'", nil)
	require.NoError(t, err)
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
	require.NoError(t, err)
	return db, svc
}

// askRelationships searches with a question that the database's model embeds. found says whether the
// relationship was compared at all.
func askRelationships(t *testing.T, db *DB, svc *search.Service) (similarity float64, found bool) {
	t.Helper()
	question, err := db.QueryEmbeddingForDB(db.defaultDatabaseName()).EmbedQuery(t.Context(), "question")
	require.NoError(t, err)
	everything := -1.0
	response, err := svc.SearchRelationships(t.Context(), "", question, &search.SearchOptions{Limit: 1, Relationships: true, MinSimilarity: &everything})
	require.NoError(t, err)
	if len(response.Results) == 0 {
		return 0, false
	}
	return response.Results[0].Similarity, true
}

// TestRelationshipVectorsAreThoseOfTheModelInUse goes through everything that changes
// which model works for a database. Whatever it was, no search compares vectors of two
// models from the first one on, the relationship is embedded by the new model without
// any write, and a restart finds its vector saved. A new way to change the model belongs
// into this table.
func TestRelationshipVectorsAreThoseOfTheModelInUse(t *testing.T) {
	for name, event := range map[string]struct {
		prepare func(*modelWorld)
		running func(*DB, *modelWorld) // changes the model of a running database
		stopped func(*modelWorld)      // or while it is stopped
	}{
		"another shared model is loaded": {running: func(db *DB, w *modelWorld) {
			w.shared = newAxisModel("second", 2)
			db.SetDefaultEmbedConfig(w.sharedConfig())
			db.SetEmbedder(w.shared)
		}},
		"another shared model is loaded without its configuration": {running: func(db *DB, w *modelWorld) {
			w.shared = newAxisModel("second", 2)
			db.SetEmbedder(w.shared)
		}},
		"the configuration of the shared model changes": {running: func(db *DB, w *modelWorld) {
			w.sharedPool, w.shared = 2, newAxisModel("shared", 2)
			db.SetEmbedder(w.shared)
			db.SetDefaultEmbedConfig(w.sharedConfig())
		}},
		"the database gets a model of its own": {running: func(db *DB, w *modelWorld) {
			w.hasOwn = true
			w.ownWorks.Store(true)
			db.SetEmbedConfigForDB(w.resolver())
		}},
		"the database loses its own model": {prepare: func(w *modelWorld) {
			w.hasOwn = true
			w.ownWorks.Store(true)
		}, running: func(db *DB, w *modelWorld) {
			w.hasOwn = false
			db.SetEmbedConfigForDB(nil)
		}},
		"its own model becomes reachable, and a stand-in ends": {prepare: func(w *modelWorld) { w.hasOwn = true }, running: func(_ *DB, w *modelWorld) {
			w.ownWorks.Store(true)
		}},
		"a restart with another shared model": {stopped: func(w *modelWorld) { w.shared = newAxisModel("second", 2) }},
		"a restart with another configuration of it": {stopped: func(w *modelWorld) {
			w.sharedPool, w.shared = 2, newAxisModel("shared", 2)
		}},
		"a restart where a stand-in is needed": {prepare: func(w *modelWorld) {
			w.hasOwn = true
			w.ownWorks.Store(true)
		}, stopped: func(w *modelWorld) { w.ownWorks.Store(false) }},
		"a restart after a stand-in": {prepare: func(w *modelWorld) { w.hasOwn = true }, stopped: func(w *modelWorld) { w.ownWorks.Store(true) }},
	} {
		for _, saves := range []string{"saved", "its save fails"} {
			t.Run(name+", "+saves, func(t *testing.T) {
				dir := t.TempDir()
				w := &modelWorld{shared: newAxisModel("shared", 0), own: newAxisModel("own", 1)}
				if event.prepare != nil {
					event.prepare(w)
				}
				db, svc := w.open(t, dir)
				require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)
				var blocked string
				if saves != "saved" {
					// The vectors of the first model wait for a save that works.
					state, err := db.activeSearchStateDir(db.defaultDatabaseName())
					require.NoError(t, err)
					blocked = filepath.Join(state, "bm25.v2.relationships")
					require.NoError(t, os.Remove(blocked))
					require.NoError(t, os.MkdirAll(filepath.Join(blocked, "occupied"), 0o755))
					before := w.working()
					asked := before.asked.Load()
					_, err = db.ExecuteCypher(t.Context(), "MATCH ()-[r:CITES]->() SET r.reason = 'another zephyrine bridge'", nil)
					require.NoError(t, err)
					require.Eventually(t, func() bool { return before.asked.Load() > asked }, 20*time.Second, 5*time.Millisecond)
				}
				if event.stopped != nil {
					_ = db.Close() // it reports the save that failed
				}
				if blocked != "" {
					require.NoError(t, os.RemoveAll(blocked))
				}
				if event.stopped != nil {
					event.stopped(w)
					db, svc = w.open(t, dir)
				} else {
					event.running(db, w)
				}
				require.Eventually(t, func() bool {
					similarity, found := askRelationships(t, db, svc)
					if found {
						assert.Equal(t, 1.0, similarity, "vectors of two models were compared")
					}
					return found
				}, 20*time.Second, time.Millisecond, "nobody embeds the relationship")
				require.NoError(t, db.Close())

				w.shared.asked.Store(0)
				w.own.asked.Store(0)
				db, svc = w.open(t, dir)
				require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)
				similarity, found := askRelationships(t, db, svc)
				require.True(t, found)
				require.Equal(t, 1.0, similarity)
				require.Zero(t, w.shared.asked.Load()+w.own.asked.Load(), "its vector was saved")
				require.NoError(t, db.Close())
			})
		}
	}
}

// TestModelThatBecomesReachableIsUsedBeforeASearch: the relationships are embedded as
// soon as the model is there, not at the first search that needs them.
func TestModelThatBecomesReachableIsUsedBeforeASearch(t *testing.T) {
	w := &modelWorld{shared: newAxisModel("shared", 0), own: newAxisModel("own", 1), hasOwn: true}
	db, svc := w.open(t, t.TempDir())
	require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)
	w.ownWorks.Store(true)
	_, err := db.QueryEmbeddingForDB(db.defaultDatabaseName()).EmbedQuery(t.Context(), "question") // loads it
	require.NoError(t, err)
	require.Eventually(t, func() bool { return w.own.asked.Load() == 1 && svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)
	similarity, found := askRelationships(t, db, svc)
	require.True(t, found)
	require.Equal(t, 1.0, similarity)
}

// TestFirstRelationshipSaveMakesItsFolder: with the warmup deferred, relationships are
// embedded and saved before anything else of the database's search state is.
func TestFirstRelationshipSaveMakesItsFolder(t *testing.T) {
	dir := t.TempDir()
	config := func() *Config {
		c := relationshipTestConfig()
		c.Memory.EmbeddingDimensions = 8
		c.DeferSearchWarmup = true
		return c
	}
	// The relationship is there before the database has any search state.
	before := config()
	before.Memory.EmbeddingEnabled = false
	before.Memory.SearchRelationshipsEnabled = false
	before.Database.PersistSearchIndexes = false
	db, err := Open(dir, before)
	require.NoError(t, err)
	engine := storage.NewNamespacedEngine(db.baseStorage, "second")
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Doc"}})
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "CITES", Properties: map[string]any{"reason": "zephyrine bridge"}}))
	require.NoError(t, db.Close())

	model := newAxisModel("shared", 0)
	for _, start := range []string{"first", "second"} {
		db, err := Open(dir, config())
		require.NoError(t, err)
		db.SetEmbedder(model)
		svc, err := db.GetOrCreateSearchService("second", storage.NewNamespacedEngine(db.baseStorage, "second"))
		require.NoError(t, err)
		assert.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 1 }, 10*time.Second, 5*time.Millisecond, "%s start", start)
		require.NoError(t, db.Close(), "%s start", start)
		require.Equal(t, int64(1), model.asked.Load(), "%s start: its vector is saved once", start)
	}
}

// TestSearchNeverWaitsForAModelToLoad: a search with a vector of its own asks which model
// works from what is loaded. While the database's own model is being made, the search
// answers at once and nothing changes; afterwards the model counts.
func TestSearchNeverWaitsForAModelToLoad(t *testing.T) {
	w := &modelWorld{shared: newAxisModel("shared", 0), own: newAxisModel("own", 1)}
	db, svc := w.open(t, t.TempDir())
	require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)

	entered, finish := make(chan struct{}, 8), make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(finish) }) }
	t.Cleanup(release)
	db.embedderFactory = func(context.Context, *embed.Config) (embed.Embedder, error) {
		entered <- struct{}{}
		<-finish
		return w.own, nil
	}
	search := func(axis int) (similarity float64, found bool) {
		vector := make([]float32, 8)
		vector[axis] = 1
		everything := -1.0
		type answer struct {
			response *search.SearchResponse
			err      error
		}
		answered := make(chan answer, 1)
		go func() {
			response, err := svc.SearchRelationships(context.Background(), "", vector, &search.SearchOptions{Limit: 1, Relationships: true, MinSimilarity: &everything})
			answered <- answer{response, err}
		}()
		select {
		case got := <-answered:
			require.NoError(t, got.err)
			if len(got.response.Results) == 0 {
				return 0, false
			}
			return got.response.Results[0].Similarity, true
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the search waits for a model to load")
			return 0, false
		}
	}
	w.hasOwn = true
	db.SetEmbedConfigForDB(w.resolver())
	similarity, found := search(0)
	require.True(t, found, "nothing has changed yet")
	require.Equal(t, 1.0, similarity)
	select {
	case <-entered: // the worker loads it
	case <-time.After(20 * time.Second):
		t.Fatal("nobody loads the model")
	}
	similarity, found = search(0)
	require.True(t, found, "nothing has changed yet")
	require.Equal(t, 1.0, similarity)
	release()
	require.Eventually(t, func() bool {
		similarity, found := search(1)
		return found && similarity == 1
	}, 20*time.Second, 5*time.Millisecond)
	require.Equal(t, int64(1), w.own.asked.Load())
}

// TestSearchNeverTriesAFailedModelAgain: while a database's own model cannot be made, a
// search with a vector of its own neither tries again nor waits for an attempt.
func TestSearchNeverTriesAFailedModelAgain(t *testing.T) {
	cfg := relationshipTestConfig()
	cfg.Memory.EmbeddingDimensions = 8
	db, err := Open(t.TempDir(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
	require.NoError(t, err)
	var attempts atomic.Int64
	var block atomic.Bool
	var once sync.Once
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	db.embedderFactory = func(ctx context.Context, c *embed.Config) (embed.Embedder, error) {
		attempts.Add(1)
		if block.Load() {
			once.Do(func() { close(entered) })
			<-release
		}
		return nil, errors.New("not available")
	}
	db.SetEmbedConfigForDB(func(string) (*embed.Config, error) {
		return &embed.Config{Model: "tenant", Dimensions: 8, Provider: "ollama"}, nil
	})
	db.SetEmbedder(newAxisModel("default", 0))
	_, err = svc.SearchRelationships(t.Context(), "word", nil, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { // the worker has tried, and rests
		before := attempts.Load()
		time.Sleep(200 * time.Millisecond)
		return before > 0 && attempts.Load() == before
	}, 20*time.Second, time.Millisecond)
	v := []float32{1, 0, 0, 0, 0, 0, 0, 0}
	before := attempts.Load()
	for range 20 {
		_, err = svc.SearchRelationships(t.Context(), "", v, nil)
		require.NoError(t, err)
	}
	require.Equal(t, before, attempts.Load(), "a search with a vector of its own tried to make the model")
	block.Store(true)
	qctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	returned := make(chan error, 1)
	go func() { _, err := svc.SearchRelationships(qctx, "", v, nil); returned <- err }()
	select {
	case err := <-returned:
		require.NoError(t, err)
	case <-entered:
		t.Fatal("the search makes the model")
	case <-time.After(5 * time.Second):
		t.Fatal("the search waits for something")
	}
}
