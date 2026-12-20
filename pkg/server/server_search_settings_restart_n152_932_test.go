package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type n152932SearchFixture struct {
	db       *nornicdb.DB
	server   *Server
	adminJWT string
}

func openN152932SearchFixture(t *testing.T, dataDir string) *n152932SearchFixture {
	t.Helper()
	dbConfig := serverTestDatabaseConfig()
	dbConfig.Database.DataDir = dataDir
	dbConfig.Database.AsyncWritesEnabled = false
	dbConfig.Database.PersistSearchIndexes = false
	dbConfig.Memory.DecayEnabled = false
	dbConfig.Memory.AutoLinksEnabled = false
	dbConfig.Memory.EmbeddingEnabled = false
	dbConfig.Memory.EmbeddingDimensions = 2
	dbConfig.Memory.SearchMinSimilarity = 0
	// serve holds the search warmup gate until pkg/server installs the
	// per-database configuration resolvers.
	dbConfig.DeferSearchWarmup = true
	database, err := nornicdb.Open(dataDir, dbConfig)
	require.NoError(t, err)

	authStorage := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	authenticator, err := auth.NewAuthenticator(auth.AuthConfig{
		SecurityEnabled: true,
		JWTSecret:       []byte("test-secret-key-for-testing-only-32b"),
	}, authStorage)
	require.NoError(t, err)
	_, err = authenticator.CreateUser(context.Background(), "admin", "password123", []auth.Role{auth.RoleAdmin})
	require.NoError(t, err)

	serverConfig := DefaultConfig()
	serverConfig.Port = 0
	serverConfig.EmbeddingEnabled = false
	serverConfig.ProcessConfig = dbConfig
	server, err := New(database, authenticator, serverConfig)
	require.NoError(t, err)
	return &n152932SearchFixture{
		db:       database,
		server:   server,
		adminJWT: getAuthToken(t, authenticator, "admin"),
	}
}

func (f *n152932SearchFixture) putSearchOverrides(t *testing.T, dbName string, overrides map[string]string) {
	t.Helper()
	response := makeRequest(t, f.server, http.MethodPut, "/admin/databases/"+dbName+"/config",
		map[string]any{"overrides": overrides}, "Bearer "+f.adminJWT)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var body map[string]any
	require.NoError(t, json.NewDecoder(bytes.NewReader(response.Body.Bytes())).Decode(&body))
	require.Equal(t, true, body["rebuildTriggered"], response.Body.String())
}

func waitForN152932SearchReady(t *testing.T, server *Server, dbName string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return server.db.GetDatabaseSearchStatus(dbName).Ready
	}, 15*time.Second, 25*time.Millisecond, "search service for %s did not become ready", dbName)
}

func n152932SearchResultCount(t *testing.T, svc *search.Service, query string, embedding []float32) int {
	t.Helper()
	opts := search.DefaultSearchOptions()
	opts.Limit = 5
	response, err := svc.Search(context.Background(), query, embedding, opts)
	require.NoError(t, err)
	require.NotNil(t, response)
	return len(response.Results)
}

func createPersistentN152932SearchNode(t *testing.T, engine storage.Engine, id, content string) {
	t.Helper()
	_, err := engine.CreateNode(t.Context(), &storage.Node{
		ID:              storage.NodeID(id),
		Labels:          []string{"Doc"},
		Properties:      map[string]any{"content": content},
		ChunkEmbeddings: [][]float32{{1, 0}},
		EmbedMeta: map[string]any{
			"has_embedding":        true,
			"embedding_model":      "test-n152-932",
			"embedding_dimensions": 2,
			"chunk_count":          1,
		},
	})
	require.NoError(t, err)
}

func TestStoredPerDatabaseSearchSettingsApplyAfterRestartN152932(t *testing.T) {
	const (
		namedDB     = "named_search"
		storedMin   = "0.9999"
		searchWord  = "quartzword"
		absentQuery = "absentword"
	)
	// Unit vector [1,0] stores cosine similarity 0.6 to this query vector:
	// above the global default threshold (0) and below the stored 0.9999.
	queryVector := []float32{0.6, 0.8}

	dataDir := t.TempDir()
	first := openN152932SearchFixture(t, dataDir)
	require.NoError(t, first.server.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: namedDB}))
	for _, dbName := range []string{first.server.dbManager.DefaultDatabaseName(), namedDB} {
		engine, err := first.server.dbManager.GetStorage(dbName)
		require.NoError(t, err)
		createPersistentN152932SearchNode(t, engine, "doc", "restart "+searchWord)
	}

	// Store the settings through the same admin API serve exposes.
	first.putSearchOverrides(t, first.server.dbManager.DefaultDatabaseName(), map[string]string{
		"db.nornic.search.min.similarity": storedMin,
	})
	first.putSearchOverrides(t, namedDB, map[string]string{
		"db.nornic.search.min.similarity": storedMin,
		"db.nornic.search.bm25.enabled":   "false",
	})
	for _, dbName := range []string{first.server.dbManager.DefaultDatabaseName(), namedDB} {
		waitForN152932SearchReady(t, first.server, dbName)
	}

	require.NoError(t, first.server.Stop(context.Background()))
	require.NoError(t, first.db.Close())

	// Restart the database and server on the same stored data.
	restarted := openN152932SearchFixture(t, dataDir)
	t.Cleanup(func() {
		stopTestServer(t, restarted.server)
		_ = restarted.db.Close()
	})
	defaultDBName := restarted.server.dbManager.DefaultDatabaseName()
	for _, dbName := range []string{defaultDBName, namedDB} {
		waitForN152932SearchReady(t, restarted.server, dbName)
	}

	defaultEngine, err := restarted.server.dbManager.GetStorage(defaultDBName)
	require.NoError(t, err)
	defaultService, err := restarted.db.GetOrCreateSearchService(defaultDBName, defaultEngine)
	require.NoError(t, err)
	namedEngine, err := restarted.server.dbManager.GetStorage(namedDB)
	require.NoError(t, err)
	namedService, err := restarted.db.GetOrCreateSearchService(namedDB, namedEngine)
	require.NoError(t, err)

	// Default database: the stored threshold rejects the vector hit while BM25
	// still finds the document by its word.
	require.Equal(t, 0, n152932SearchResultCount(t, defaultService, absentQuery, queryVector),
		"default database vector search must honour the stored minimum similarity")
	require.Equal(t, 1, n152932SearchResultCount(t, defaultService, searchWord, nil),
		"default database word search must keep using BM25")

	// Named database: the stored threshold rejects the vector hit and the stored
	// BM25 switch disables word search.
	require.Equal(t, 0, n152932SearchResultCount(t, namedService, absentQuery, queryVector),
		"named database vector search must honour the stored minimum similarity")
	require.Equal(t, 0, n152932SearchResultCount(t, namedService, searchWord, nil),
		"named database word search must honour the stored BM25 switch")
}
