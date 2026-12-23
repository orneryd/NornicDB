package server

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestHTTPMemoryEpisodeSessionSignal(t *testing.T) {
	s, users := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Memory.DecayEnabled = true
		c.Memory.DecayInterval = time.Hour
	}, nil)
	base := storage.UnwrapEngine(s.db.GetBaseStorageForManager()).(*storage.BadgerEngine)
	// Drain on demand to test multiple accesses inside one flush without sleeps.
	acc := knowledgepolicy.NewAccessAccumulator(true, 0)
	base.SetAccessAccumulator(acc)
	flusher := knowledgepolicy.NewAccessFlusher(acc, base, time.Hour)
	flusher.SetPropertySuppression(base.ScorerForNamespace, base, nil)
	_, err := s.db.CreateNodeWithID(t.Context(), "episode", []string{"MemoryEpisode"}, map[string]any{"content": "calendar"})
	require.NoError(t, err)
	token := getAuthToken(t, users, "admin")
	handler := s.buildRouter()
	read := func(session string) {
		req := httptest.NewRequest("POST", "/db/nornic/tx/commit", strings.NewReader(`{"statements":[{"statement":"MATCH (n:MemoryEpisode) RETURN n"}]}`))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Query-Session", session)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		require.Equal(t, 200, rr.Code, rr.Body.String())
		require.Contains(t, rr.Body.String(), "calendar")
	}
	load := func() *knowledgepolicy.AccessMetaEntry {
		flusher.Flush()
		got, err := base.ReadAccessMeta(knowledgepolicy.AccessMetaReadRequest{Mode: knowledgepolicy.AccessMetaReadPoint, EntityID: "nornic:episode"})
		require.NoError(t, err)
		require.NotNil(t, got.Entry)
		return got.Entry
	}
	read("")
	anonymous := load()
	require.NotContains(t, anonymous.KalmanFilters, "crossSessionAccessRate")
	read("a")
	read("a")
	first := load()

	require.Equal(t, "a", first.Overflow["lastSessionId"])
	require.EqualValues(t, 3, first.Fixed.AccessCount)
	require.EqualValues(t, 1, first.Overflow["crossSessionAccessRate"])
	read("a")
	require.EqualValues(t, 1, load().Overflow["crossSessionAccessRate"])
	read("b")
	read("c")
	next := load()
	require.Equal(t, "c", next.Overflow["lastSessionId"])
	require.EqualValues(t, 6, next.Fixed.AccessCount)
	require.Greater(t, next.Overflow["crossSessionAccessRate"].(float64), 1.0)
	read("c")
	read("")
	repeated := load()
	require.EqualValues(t, 8, repeated.Fixed.AccessCount)
	require.Equal(t, "c", repeated.Overflow["lastSessionId"])
	require.Equal(t, next.KalmanFilters["crossSessionAccessRate"], repeated.KalmanFilters["crossSessionAccessRate"])
	node, err := base.GetNode(t.Context(), "nornic:episode")
	require.NoError(t, err)
	require.NotContains(t, node.Properties, "lastSessionId")
	require.NotContains(t, node.Properties, "crossSessionAccessRate")
}
