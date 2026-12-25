package nornicdb

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/stretchr/testify/require"
)

// countingEmbedder counts the texts of the relationship it is asked for.
type countingEmbedder struct {
	staticTestEmbedder
	name  string
	asked atomic.Int64
}

func (e *countingEmbedder) Model() string { return e.name }

func (e *countingEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	if strings.Contains(text, "zephyrine") {
		e.asked.Add(1)
	}
	return e.staticTestEmbedder.Embed(ctx, text)
}

func (e *countingEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, text := range texts {
		out[i], _ = e.Embed(ctx, text)
	}
	return out, nil
}

func relationshipTestConfig() *Config {
	config := plaintextTestConfig()
	config.Database.PersistSearchIndexes = true
	config.Memory.EmbeddingEnabled = true
	config.Memory.SearchRelationshipsEnabled = true
	config.Memory.DecayEnabled = false
	config.Memory.AutoLinksEnabled = false
	return config
}

// relationshipStart opens dir with one relationship, waits until it has a vector and
// closes again. It returns how often shared was asked to embed it.
func relationshipStart(t *testing.T, dir string, change func(*Config), before func(*DB)) int64 {
	t.Helper()
	return relationshipStartWith(t, dir, "", change, before)
}

// relationshipStartWith does it with a loaded model of that name, the configured one if
// it is empty.
func relationshipStartWith(t *testing.T, dir, loaded string, change func(*Config), before func(*DB)) int64 {
	t.Helper()
	config := relationshipTestConfig()
	change(config)
	db, err := Open(dir, config)
	require.NoError(t, err)
	if before != nil {
		before(db)
	}
	embedder := &countingEmbedder{staticTestEmbedder: staticTestEmbedder{dims: config.Memory.EmbeddingDimensions}, name: loaded}
	if loaded == "" {
		embedder.name = config.Memory.EmbeddingModel
	}
	db.SetEmbedder(embedder)
	_, err = db.ExecuteCypher(t.Context(), "MERGE (a:Doc {name: 'a'}) MERGE (b:Doc {name: 'b'}) MERGE (a)-[:CITES {reason: 'zephyrine bridge'}]->(b)", nil)
	require.NoError(t, err)
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)
	require.NoError(t, db.Close())
	return embedder.asked.Load()
}

func sameConfig(*Config) {}

// TestRelationshipsAreEmbeddedAgainWhenTheirVectorsWouldDiffer: saved vectors of
// relationships serve the next start only while everything that makes them is as it
// was. Each setting is changed alone.
func TestRelationshipsAreEmbeddedAgainWhenTheirVectorsWouldDiffer(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"provider":             func(c *Config) { c.Memory.EmbeddingProvider = "another" },
		"mode":                 func(c *Config) { c.Memory.EmbeddingMode = "another" },
		"model":                func(c *Config) { c.Memory.EmbeddingModel = "another" },
		"width":                func(c *Config) { c.Memory.EmbeddingDimensions = 512 },
		"address":              func(c *Config) { c.Memory.EmbeddingAPIURL = "http://127.0.0.1:1/another" },
		"context":              func(c *Config) { c.Memory.EmbeddingCtxType = 1 },
		"pooling":              func(c *Config) { c.Memory.EmbeddingPoolingType = 2 },
		"attention":            func(c *Config) { c.Memory.EmbeddingAttentionType = 1 },
		"chunk size":           func(c *Config) { c.EmbeddingWorker.ChunkSize = 77 },
		"overlap":              func(c *Config) { c.EmbeddingWorker.ChunkOverlap = 7 },
		"include":              func(c *Config) { c.EmbeddingWorker.PropertiesInclude = []string{"reason"} },
		"exclude":              func(c *Config) { c.EmbeddingWorker.PropertiesExclude = []string{"other"} },
		"relationship include": func(c *Config) { c.EmbeddingWorker.RelationshipPropertiesInclude = []string{"reason"} },
		"relationship exclude": func(c *Config) { c.EmbeddingWorker.RelationshipPropertiesExclude = []string{"other"} },
		"type in the text":     func(c *Config) { c.EmbeddingWorker.IncludeLabels = !c.EmbeddingWorker.IncludeLabels },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.Equal(t, int64(1), relationshipStart(t, dir, sameConfig, nil), "the first start embeds it")
			require.Zero(t, relationshipStart(t, dir, sameConfig, nil), "the saved vector serves the same settings")
			require.Equal(t, int64(1), relationshipStart(t, dir, change, nil), "changed")
			require.Zero(t, relationshipStart(t, dir, change, nil), "changed, the second time")
		})
	}
}

// TestRelationshipVectorsNameTheModelThatWorked: where a database's own model cannot be
// made, the shared one embeds its relationships. Their vectors count only
// while it embeds the questions as well, and the own model's only while that does.
func TestRelationshipVectorsNameTheModelThatWorked(t *testing.T) {
	dir := t.TempDir()
	own := &countingEmbedder{staticTestEmbedder: staticTestEmbedder{dims: DefaultConfig().Memory.EmbeddingDimensions}, name: "own"}
	withOwn := func(works bool) func(*DB) {
		return func(db *DB) {
			db.embedderFactory = func(context.Context, *embed.Config) (embed.Embedder, error) {
				if !works {
					return nil, errors.New("not reachable")
				}
				return own, nil
			}
			db.SetEmbedConfigForDB(func(string) (*embed.Config, error) {
				return &embed.Config{Provider: "ollama", Model: "own", Dimensions: own.dims}, nil
			})
		}
	}
	require.Equal(t, int64(1), relationshipStart(t, dir, sameConfig, withOwn(false)), "the shared model stands in")
	require.Zero(t, relationshipStart(t, dir, sameConfig, withOwn(false)), "it still does")
	require.Zero(t, own.asked.Load())
	require.Zero(t, relationshipStart(t, dir, sameConfig, withOwn(true)))
	require.Equal(t, int64(1), own.asked.Load(), "the own model embeds it itself")
	require.Zero(t, relationshipStart(t, dir, sameConfig, withOwn(true)))
	require.Equal(t, int64(1), own.asked.Load(), "and once only")
	require.Equal(t, int64(1), relationshipStart(t, dir, sameConfig, withOwn(false)),
		"it stands in again: it embeds the questions, so it embeds the relationship too")
	require.Zero(t, relationshipStart(t, dir, sameConfig, withOwn(false)))
	require.Equal(t, int64(1), relationshipStart(t, dir, sameConfig, withOwn(true))+own.asked.Load()-1, "and the own model once more")
}

// TestRelationshipVectorsNameTheLoadedModel: a loaded model that says another name than
// the configuration is taken by its word.
func TestRelationshipVectorsNameTheLoadedModel(t *testing.T) {
	dir := t.TempDir()
	require.Equal(t, int64(1), relationshipStartWith(t, dir, "old", sameConfig, nil))
	require.Zero(t, relationshipStartWith(t, dir, "old", sameConfig, nil))
	require.Equal(t, int64(1), relationshipStartWith(t, dir, "new", sameConfig, nil))
}

// TestRelationshipsFollowTheModelInUse: vectors wait for the model, and a model that
// replaces another while the database runs embeds the relationships anew.
func TestRelationshipsFollowTheModelInUse(t *testing.T) {
	dir := t.TempDir()
	require.Equal(t, int64(1), relationshipStart(t, dir, sameConfig, nil))
	config := relationshipTestConfig()
	db, err := Open(dir, config)
	require.NoError(t, err)
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
	require.NoError(t, err)
	_, err = svc.SearchRelationships(t.Context(), "zephyrine", nil, nil) // waits for the index
	require.NoError(t, err)
	require.Zero(t, svc.RelationshipEmbeddingCount(), "no model is loaded: search by words only")
	loaded := func(name string) *countingEmbedder {
		e := &countingEmbedder{staticTestEmbedder: staticTestEmbedder{dims: config.Memory.EmbeddingDimensions}, name: name}
		db.SetEmbedder(e)
		return e
	}
	first := loaded(config.Memory.EmbeddingModel)
	require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)
	require.Zero(t, first.asked.Load(), "the saved vector is that of this model")
	second := loaded("another")
	require.Eventually(t, func() bool { return second.asked.Load() == 1 && svc.RelationshipEmbeddingCount() == 1 }, 20*time.Second, 5*time.Millisecond)
	require.NoError(t, db.Close())
}

// TestRelationshipListsCountAsSets: the order of the property lists changes no text.
func TestRelationshipListsCountAsSets(t *testing.T) {
	policy := func(include, exclude []string) string {
		return relationshipEmbedPolicy(&EmbedWorkerConfig{PropertiesInclude: include, RelationshipPropertiesExclude: exclude})
	}
	require.Equal(t, policy([]string{"a", "b"}, []string{"x", "y"}), policy([]string{"b", "a", "b"}, []string{"y", "x"}))
	require.NotEqual(t, policy([]string{"a", "b"}, nil), policy([]string{"a"}, nil))
	require.NotEqual(t, policy([]string{"a", "b"}, nil), policy([]string{"a, b"}, nil))
	require.NotEqual(t, policy([]string{"a"}, nil), policy(nil, []string{"a"}))
}

// TestRelationshipVectorsOutlastATimeWithoutAModel: while no model works, because
// embedding is off or the model is not loaded yet, the saved vectors stay in their file,
// also if relationships are written and the database stops in order.
func TestRelationshipVectorsOutlastATimeWithoutAModel(t *testing.T) {
	dir := t.TempDir()
	require.Equal(t, int64(1), relationshipStart(t, dir, sameConfig, nil))
	for _, enabled := range []bool{false, true} {
		config := relationshipTestConfig()
		config.Memory.EmbeddingEnabled = enabled
		db, err := Open(dir, config)
		require.NoError(t, err)
		svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
		require.NoError(t, err)
		_, err = db.ExecuteCypher(t.Context(), "MATCH (a:Doc {name: 'a'}), (b:Doc {name: 'b'}) CREATE (a)-[:CITES {reason: 'written meanwhile'}]->(b)", nil)
		require.NoError(t, err)
		_, err = svc.SearchRelationships(t.Context(), "zephyrine", nil, nil) // waits for the index
		require.NoError(t, err)
		svc.WakeRelationshipEmbedding()
		svc.PersistIndexesToDisk()
		require.Zero(t, svc.RelationshipEmbeddingCount())
		require.NoError(t, db.Close())
	}
	db, err := Open(dir, relationshipTestConfig())
	require.NoError(t, err)
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
	require.NoError(t, err)
	embedder := &countingEmbedder{staticTestEmbedder: staticTestEmbedder{dims: relationshipTestConfig().Memory.EmbeddingDimensions}, name: relationshipTestConfig().Memory.EmbeddingModel}
	db.SetEmbedder(embedder)
	require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == 3 }, 20*time.Second, 5*time.Millisecond)
	require.Zero(t, embedder.asked.Load(), "the model is asked for the two new ones only")
	require.NoError(t, db.Close())
}
