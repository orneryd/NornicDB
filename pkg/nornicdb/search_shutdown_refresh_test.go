package nornicdb

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// shutdownRefreshGate pauses the first pending search refresh read and any
// second one, and counts how many queued refreshes the flush tried to read.
// The gate deliberately ignores context cancellation: it models vector work
// already inside the index, which shutdown cannot cancel once admitted.
type shutdownRefreshGate struct {
	storage.Engine
	prefix        string
	entered       chan struct{}
	releaseFirst  chan struct{}
	secondEntered chan struct{}
	releaseRest   chan struct{}
	reads         atomic.Int32
	firstOnce     sync.Once
	secondOnce    sync.Once
	releaseOnce   sync.Once
	restOnce      sync.Once
}

func newShutdownRefreshGate(engine storage.Engine, prefix string) *shutdownRefreshGate {
	return &shutdownRefreshGate{
		Engine:        engine,
		prefix:        prefix,
		entered:       make(chan struct{}),
		releaseFirst:  make(chan struct{}),
		secondEntered: make(chan struct{}),
		releaseRest:   make(chan struct{}),
	}
}

func (g *shutdownRefreshGate) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if strings.HasPrefix(string(id), g.prefix) {
		switch g.reads.Add(1) {
		case 1:
			g.firstOnce.Do(func() { close(g.entered) })
			<-g.releaseFirst
		case 2:
			g.secondOnce.Do(func() { close(g.secondEntered) })
			<-g.releaseRest
		}
	}
	return g.Engine.GetNode(ctx, id)
}

func (g *shutdownRefreshGate) releaseFirstRead() {
	g.releaseOnce.Do(func() { close(g.releaseFirst) })
}

func (g *shutdownRefreshGate) releaseAll() {
	g.releaseFirstRead()
	g.restOnce.Do(func() { close(g.releaseRest) })
}

func shutdownRefreshConfig(dataDir string) *Config {
	cfg := plaintextTestConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.EmbeddingDimensions = 3
	cfg.Memory.SearchBM25Enabled = true
	cfg.Memory.SearchVectorEnabled = true
	cfg.Database.DataDir = dataDir
	cfg.Database.PersistSearchIndexes = true
	return cfg
}

// A database stop must not drain queued search refreshes into an index that
// Close is retiring. With one refresh already inside its storage read, Close
// waits for that accepted unit, then skips every remaining queued node. The
// persisted snapshot stays on disk and the next start rebuilds the stored
// writes from storage, so nothing the database acknowledged is lost.
func TestDatabaseCloseStopsQueuedSearchRefreshes(t *testing.T) {
	const (
		prefix = "shutdown-refresh-"
		count  = 8
	)
	dataDir := t.TempDir()
	db, err := Open(dataDir, shutdownRefreshConfig(dataDir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	defaultName := db.defaultDatabaseName()
	_, err = db.EnsureSearchIndexes(t.Context(), defaultName, nil, SearchIndexBuildWait)
	require.NoError(t, err)
	waitDBWorkIdle(t, db)

	// Bind the database's search service to a gate around storage reads, then
	// build it so the persisted population certificate covers this source.
	db.ResetSearchService(defaultName)
	gate := newShutdownRefreshGate(db.storage, prefix)
	t.Cleanup(gate.releaseAll)
	svc, err := db.EnsureSearchIndexes(t.Context(), defaultName, gate, SearchIndexBuildWait)
	require.NoError(t, err)
	require.True(t, svc.IsReady())
	waitDBWorkIdle(t, db)

	db.searchServicesMu.RLock()
	entry := db.searchServices[defaultName]
	db.searchServicesMu.RUnlock()
	require.NotNil(t, entry)
	require.Same(t, svc, entry.svc)
	entry.pendingFlushDelay = time.Hour

	for i := 0; i < count; i++ {
		vector := make([]float32, 3)
		vector[i%len(vector)] = 1
		_, err := db.storage.CreateNode(t.Context(), &storage.Node{
			ID:              storage.NodeID(fmt.Sprintf("%s%d", prefix, i)),
			Labels:          []string{"Doc"},
			Properties:      map[string]any{"content": fmt.Sprintf("shutdownword%d", i)},
			ChunkEmbeddings: [][]float32{vector},
		})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		entry.pendingMu.Lock()
		defer entry.pendingMu.Unlock()
		return len(entry.pendingOps) == count
	}, 5*time.Second, time.Millisecond, "storage events did not queue every pending refresh")

	// Start the deferred flush deterministically after the writes are queued.
	entry.pendingFlushMu.Lock()
	if entry.pendingFlushTimer != nil {
		entry.pendingFlushTimer.Stop()
		entry.pendingFlushTimer = nil
	}
	entry.pendingFlushMu.Unlock()
	entry.pendingFlushDelay = 5 * time.Millisecond
	db.ensurePendingFlush(entry)

	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("pending search refresh never started reading")
	}

	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	require.Eventually(t, func() bool {
		return db.work.Closing() && svc.Closed()
	}, 5*time.Second, time.Millisecond, "database stop did not reach the search service")
	select {
	case err := <-closed:
		t.Fatalf("DB.Close returned while the accepted refresh read was still held: %v", err)
	default:
	}

	gate.releaseFirstRead()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-gate.secondEntered:
		t.Fatal("DB.Close ran another queued search refresh after shutdown began")
	case <-time.After(2 * time.Second):
		t.Fatal("DB.Close did not finish after the in-flight refresh was released")
	}
	require.EqualValues(t, 1, gate.reads.Load(),
		"shutdown read %d queued node mutations; only the accepted in-flight refresh may run", gate.reads.Load())

	base, err := searchPersistenceBasePath(dataDir, defaultName)
	require.NoError(t, err)
	require.DirExists(t, base, "normal Close discarded the durable search snapshot")

	// The pending refreshes were dropped from memory, not from storage: the
	// next start must find every stored vector, rebuilding any snapshot that
	// no longer certifies this database source.
	reopened, err := Open(dataDir, shutdownRefreshConfig(dataDir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	rebuilt, err := reopened.EnsureSearchIndexes(context.Background(), reopened.defaultDatabaseName(), nil, SearchIndexBuildWait)
	require.NoError(t, err)
	require.Equal(t, count, rebuilt.EmbeddingCount(), "restart lost stored vectors or reused a snapshot missing them")
	for i := 0; i < count; i++ {
		word := fmt.Sprintf("shutdownword%d", i)
		require.Equal(t, 1, consumerDBHits(t, rebuilt, word), "restart lost stored node %s", word)
	}
}
