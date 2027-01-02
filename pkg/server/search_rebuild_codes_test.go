package server

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A rebuild over HTTP begins with new files. The codes of the vectors are made for these,
// beside searches, and lie with them afterwards; those of the old files are gone.
func TestHTTPRebuildMakesTheCodesOfItsVectors(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000000")
	var config *nornicdb.Config
	server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Database.PersistSearchIndexes = true
		config = c
	}, nil)
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	const database = "coded"
	require.NoError(t, server.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: database}))
	run := func(statement string) string {
		answer := makeRequest(t, server, http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{"statements": []any{map[string]any{"statement": statement}}}, token)
		assert.Equal(t, http.StatusOK, answer.Code)
		var body struct{ Results, Errors json.RawMessage } // each answer has a bookmark of its own
		assert.NoError(t, json.NewDecoder(answer.Body).Decode(&body))
		if string(body.Errors) != "[]" { // as before: while a rebuild goes on, a search is told to come back
			assert.Contains(t, string(body.Errors), "search index being built", statement)
			return ""
		}
		return string(body.Results)
	}
	run("CREATE VECTOR INDEX vectors FOR (n:Doc) ON (n.v) OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}")
	run("UNWIND range(0, 2100) AS i CREATE (:Doc {name: 'n' + i, text: 'word' + i, v: [1.0, i % 97, i % 89, i % 7]})")
	rebuild := func() {
		t.Helper()
		answer := makeRequest(t, server, http.MethodPost, "/nornicdb/search/rebuild", map[string]any{"database": database}, token)
		require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
	}
	const ask = "CALL db.index.vector.queryNodes('vectors', 10, [1.0, 50, 40, 3]) YIELD node, score RETURN node.name, score"
	// Elsewhere the server makes no codes (vector_file_residency_portable.go).
	makesCodes := runtime.GOOS == "linux" || runtime.GOOS == "windows"
	coded := func() string { // searches until they are made
		t.Helper()
		if !makesCodes {
			return ""
		}
		var files []string
		require.Eventually(t, func() bool {
			run(ask)
			files, _ = filepath.Glob(filepath.Join(config.Database.DataDir, "search", database, "*", "vectors.vec.codes"))
			return server.db.GetDatabaseSearchStatus(database).VectorStorage.CodedVectors >= 2048 && len(files) == 1
		}, time.Minute, 5*time.Millisecond, "%v", server.db.GetDatabaseSearchStatus(database).VectorStorage)
		return files[0]
	}
	rebuild()
	first := coded()
	hits := func(answer string) (names []string, scores []float64) {
		var results []struct{ Data []struct{ Row []any } }
		assert.NoError(t, json.Unmarshal([]byte(answer), &results))
		for _, hit := range results[0].Data {
			names, scores = append(names, hit.Row[0].(string)), append(scores, hit.Row[1].(float64))
		}
		return names, scores
	}
	// While a service gives way to the next one, searches score with another rounding of the
	// last float32 digit, as they do without codes.
	same := func(want, got string) {
		wantNames, wantScores := hits(want)
		gotNames, gotScores := hits(got)
		assert.Equal(t, wantNames, gotNames)
		assert.InDeltaSlice(t, wantScores, gotScores, 2e-7)
	}
	want := run(ask)
	names, _ := hits(want)
	require.Len(t, names, 10)

	stop := make(chan struct{})
	var searches sync.WaitGroup
	end := sync.OnceFunc(func() { close(stop); searches.Wait() })
	defer end()
	for range 2 {
		searches.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					if got := run(ask); got != "" {
						same(want, got)
					}
				}
			}
		})
	}
	rebuild()
	end()
	second := coded()
	if makesCodes {
		require.NotEqual(t, first, second)
		require.NoFileExists(t, first)
	}
	same(want, run(ask))
}
