package nornicdb

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// searchMessages keeps what the search services of a database log.
type searchMessages struct {
	mu    sync.Mutex
	lines []string
	each  func(string)
}

func (m *searchMessages) logger() *slog.Logger {
	return slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
		m.mu.Lock()
		m.lines = append(m.lines, r.Message)
		each := m.each
		m.mu.Unlock()
		if each != nil {
			each(r.Message)
		}
		return nil
	}))
}

func (m *searchMessages) matching(pattern string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var found []string
	for _, line := range m.lines {
		if match := regexp.MustCompile(pattern).FindString(line); match != "" {
			found = append(found, match)
		}
	}
	return found
}

// TestOrderlyStopSavesSearchIndexes: a database that is closed after writes saves
// its search indexes, after the storage marker, and the next start finds every
// node in them as it is stored.
func TestOrderlyStopSavesSearchIndexes(t *testing.T) {
	const count = 60
	dataDir := t.TempDir()
	open := func(messages *searchMessages) *DB {
		cfg := shutdownRefreshConfig(dataDir)
		cfg.Logger = messages.logger()
		db, err := Open(dataDir, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		_, err = db.EnsureSearchIndexes(t.Context(), db.defaultDatabaseName(), nil, SearchIndexBuildWait)
		require.NoError(t, err)
		waitDBWorkIdle(t, db)
		return db
	}
	first := &searchMessages{}
	db := open(first)
	for i := range count {
		_, err := db.storage.CreateNode(t.Context(), &storage.Node{
			ID: storage.NodeID(fmt.Sprintf("n%d", i)), Labels: []string{"Doc"},
			Properties:      map[string]any{"content": fmt.Sprintf("word%d", i)},
			ChunkEmbeddings: [][]float32{{1, float32(i) / count, 0}},
		})
		require.NoError(t, err)
	}
	svc, err := db.EnsureSearchIndexes(t.Context(), db.defaultDatabaseName(), nil, SearchIndexBuildWait)
	require.NoError(t, err)
	requireIndexed(t, svc, count, "live writes")
	waitDBWorkIdle(t, db)

	marker := &startupMaintenanceEngine{Engine: db.baseStorage}
	db.baseStorage = marker
	var markedBeforeSave []string
	first.mu.Lock()
	first.each = func(line string) {
		if strings.Contains(line, "Persisting search indexes") {
			markedBeforeSave = append([]string{}, marker.shutdownOperations...)
		}
	}
	first.mu.Unlock()
	require.NoError(t, db.Close())
	require.Equal(t, []string{"flush", "mark"}, markedBeforeSave, "the storage marker comes before the save of the search indexes")

	second := &searchMessages{}
	db = open(second)
	require.Equal(t, []string{fmt.Sprintf("Search indexes loaded from disk (BM25: %d docs, vector: %d); skipping node-iteration rebuild", count, count)},
		second.matching(`Search indexes loaded from disk \(BM25: \d+ docs, vector: \d+\); skipping node-iteration rebuild`))
	svc, err = db.EnsureSearchIndexes(t.Context(), db.defaultDatabaseName(), nil, SearchIndexBuildWait)
	require.NoError(t, err)
	require.Equal(t, count, svc.FulltextDocCount())
	require.Equal(t, count, svc.EmbeddingCount())
}
