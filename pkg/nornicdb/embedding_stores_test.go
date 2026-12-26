package nornicdb

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// openTwoStores opens a server's database with a catalog. The database "shared" is in the
// main store, "own" has a store of its own, as CREATE DATABASE makes it by default.
func openTwoStores(t *testing.T) (*DB, *multidb.DatabaseManager) {
	t.Helper()
	db := openEmbeddingPauseDB(t, t.TempDir())
	config := multidb.DefaultConfig()
	config.IsolatedStores = db.IsolatedStoreConfig()
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), config)
	require.NoError(t, err)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
	db.SetEmbeddingStoreCatalog(manager)
	for name, layout := range map[string]string{"shared": multidb.StorageShared, "own": multidb.StorageIsolated} {
		require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: name, Options: map[string]string{multidb.OptionStorageLayout: layout}}))
	}
	return db, manager
}

func storeOf(t *testing.T, manager *multidb.DatabaseManager, name string) storage.Engine {
	t.Helper()
	engine, err := manager.BackgroundGraphStore(name)
	require.NoError(t, err)
	return engine
}

func createDoc(t *testing.T, engine storage.Engine, id, text string) {
	t.Helper()
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"content": text, "other": "not for the provider"}})
	require.NoError(t, err)
}

// The operations of the embed queue and of relationship search take the same way in a store
// of its own as in the main one: the same answer, the same cancellation, the same error.
func TestEmbeddingOperationsInEitherStore(t *testing.T) {
	db, manager := openTwoStores(t)
	setEmbeddingPaused(t, db, true)
	for _, name := range []string{"shared", "own"} {
		t.Run(name, func(t *testing.T) {
			engine := storeOf(t, manager, name)
			require.IsType(t, &storage.WALEngine{}, storage.ConcreteEngine(engine))
			createDoc(t, engine, name+":a", "text")
			require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(name + ":r"), StartNode: storage.NodeID(name + ":a"), EndNode: storage.NodeID(name + ":a"), Type: "CITES", Properties: map[string]any{"content": "reason", "other": "not for the provider"}}))
			operations := map[string]func(context.Context) error{
				"refresh": func(ctx context.Context) error {
					_, err := storage.RefreshPendingEmbeddings(ctx, engine)
					return err
				},
				"candidate": func(ctx context.Context) error {
					node, err := storage.FindEmbeddingCandidate(ctx, engine)
					if err == nil {
						require.EqualValues(t, name+":a", node.ID)
						require.Empty(t, node.Properties, "only what decides whether it needs an embedding")
					}
					return err
				},
				"node": func(ctx context.Context) error {
					node, err := storage.ReadNodeForEmbedding(ctx, engine, storage.NodeID(name+":a"), []string{"content"}, nil)
					if err == nil {
						require.Equal(t, map[string]any{"content": "text"}, node.Properties)
					}
					return err
				},
				"relationship": func(ctx context.Context) error {
					edge, err := storage.ReadEdgeForEmbedding(ctx, engine, storage.EdgeID(name+":r"), storage.EmbeddingTextPolicy{Include: []string{"content"}})
					if err == nil {
						require.Equal(t, map[string]any{"content": "reason"}, edge.Properties)
					}
					return err
				},
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			for what, run := range operations {
				require.NoError(t, run(t.Context()), what)
				require.ErrorIs(t, run(canceled), context.Canceled, what)
			}
			if name == "shared" {
				db.StopEmbedQueue()
			}
			require.NoError(t, engine.Close())
			for what, run := range operations {
				require.ErrorIs(t, run(t.Context()), storage.ErrStorageClosed, what)
			}
		})
	}
}

func requireNothingKept(t *testing.T, queue *EmbedQueue) {
	t.Helper()
	queue.claimMu.Lock()
	defer queue.claimMu.Unlock()
	queue.mu.Lock()
	defer queue.mu.Unlock()
	require.Empty(t, queue.nodeRetries)
	require.Empty(t, queue.claimedNodes)
	require.Empty(t, queue.callerJobs)
	require.Empty(t, queue.nodeDeletions)
	require.Empty(t, queue.recentlyProcessed)
	require.Empty(t, queue.loggedSkip)
}

// A failed node of a stopped database is not gone: it is not tried, does not count as
// long as nothing could embed it, and is embedded once the database runs again. That is so
// with and without a pause, and nothing else has to wake the queue.
func TestFailedNodeWaitsForItsStoppedDatabase(t *testing.T) {
	for _, test := range []struct {
		name   string
		paused bool
	}{{"own", false}, {"own", true}, {"shared", false}, {"shared", true}} {
		t.Run(fmt.Sprintf("%s/paused=%t", test.name, test.paused), func(t *testing.T) {
			name, paused := test.name, test.paused
			db, manager := openTwoStores(t)
			queue := db.GetEmbedQueue()
			queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = 200*time.Millisecond, 200*time.Millisecond
			failing := &failingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
			failing.fail.Store(true)
			require.True(t, db.SetEmbedder(failing))
			createDoc(t, storeOf(t, manager, name), name+":a", "fails first")
			db.EmbedExisting(t.Context())
			require.Eventually(t, func() bool { return queue.Stats().Failed > 0 && queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
			setEmbeddingPaused(t, db, paused)
			require.Eventually(t, func() bool { return embeddingStatus(t, db).Pending == 1 }, 10*time.Second, time.Millisecond)

			require.NoError(t, manager.SetDatabaseStatus(t.Context(), name, "offline"))
			require.Eventually(t, func() bool { return queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
			require.Zero(t, embeddingStatus(t, db).Pending)
			failed := queue.Stats().Failed
			time.Sleep(700 * time.Millisecond) // the next attempt would be due
			require.Equal(t, failed, queue.Stats().Failed)
			failing.fail.Store(false)
			require.NoError(t, manager.SetDatabaseStatus(t.Context(), name, "online"))
			if paused {
				require.Equal(t, 1, embeddingStatus(t, db).Pending)
				setEmbeddingPaused(t, db, false)
			}
			require.Eventually(t, func() bool { return queue.Stats().Processed == 1 && embeddingStatus(t, db).Pending == 0 }, 10*time.Second, time.Millisecond)
		})
	}
}

// A database is stopped while one of its nodes is at the provider. The vector can't be
// saved then; the node is not lost and is embedded after the start.
func TestNodeInWorkWhenItsDatabaseIsStopped(t *testing.T) {
	for _, name := range []string{"own", "shared"} {
		t.Run(name, func(t *testing.T) {
			db, manager := openTwoStores(t)
			queue := db.GetEmbedQueue()
			queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = 200*time.Millisecond, 200*time.Millisecond
			gated := newGatedEmbedder()
			t.Cleanup(gated.open)
			require.True(t, db.SetEmbedder(gated))
			store := storeOf(t, manager, name)
			createDoc(t, store, name+":a", "in work")
			db.EmbedExisting(t.Context())
			awaitProviderRequest(t, gated)
			require.NoError(t, manager.SetDatabaseStatus(t.Context(), name, "offline"))
			gated.open()
			require.Eventually(t, func() bool { return queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
			require.NoError(t, manager.SetDatabaseStatus(t.Context(), name, "online"))
			require.Eventually(t, func() bool {
				node, err := store.GetNode(t.Context(), storage.NodeID(name+":a"))
				return err == nil && len(node.ChunkEmbeddings) == 1
			}, 10*time.Second, 10*time.Millisecond)
		})
	}
}

// The queue is told of a deletion, by the node or with the whole database. It keeps nothing
// of what is gone, and the status shows that without reading a node, paused or not.
func TestDeletedNodesLeaveNothingInTheQueue(t *testing.T) {
	for _, paused := range []bool{false, true} {
		t.Run(fmt.Sprintf("paused=%t", paused), func(t *testing.T) {
			db, manager := openTwoStores(t)
			queue := db.GetEmbedQueue()
			queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = time.Hour, time.Hour
			failing := &failingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
			require.True(t, db.SetEmbedder(failing))
			create := func(kind string) {
				for _, name := range []string{"shared", "own"} {
					for i := range 3 {
						createDoc(t, storeOf(t, manager, name), fmt.Sprintf("%s:%s%d", name, kind, i), fmt.Sprint(name, kind, i))
					}
				}
				db.EmbedExisting(t.Context())
			}
			create("embedded")
			require.Eventually(t, func() bool { return queue.Stats().Processed == 6 }, 10*time.Second, time.Millisecond)
			failing.fail.Store(true)
			create("failed")
			require.Eventually(t, func() bool { return queue.Stats().Failed == 6 && queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
			setEmbeddingPaused(t, db, paused)
			require.Equal(t, 6, embeddingStatus(t, db).Pending)

			require.NoError(t, storeOf(t, manager, "own").DeleteNode(t.Context(), "own:failed0"))
			require.Equal(t, 5, embeddingStatus(t, db).Pending)
			queue.claimMu.Lock() // a claim is in progress: the deletion does not wait for it
			require.NoError(t, storeOf(t, manager, "shared").DeleteNode(t.Context(), "shared:failed0"))
			require.Len(t, queue.nodeRetries, 5)
			queue.claimMu.Unlock()
			require.Equal(t, 4, embeddingStatus(t, db).Pending)
			for _, name := range []string{"own", "shared"} {
				require.NoError(t, manager.DropDatabase(t.Context(), name))
			}
			require.Zero(t, embeddingStatus(t, db).Pending)
			requireNothingKept(t, queue)
		})
	}
}

// A restore replaces the store, and with it the failed nodes the queue knows.
func TestRestoreForgetsTheFailedNodesOfTheReplacedStore(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	queue := db.GetEmbedQueue()
	queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = time.Hour, time.Hour
	failing := &failingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
	failing.fail.Store(true)
	require.True(t, db.SetEmbedder(failing))
	create := func(id string) {
		_, err := db.CreateNodeWithID(t.Context(), id, []string{"Doc"}, map[string]any{"content": id})
		require.NoError(t, err)
	}
	fails := func(count int) {
		require.Eventually(t, func() bool { return queue.Stats().Failed == count && queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
	}
	create("in the backup")
	fails(1)
	backup := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, db.Backup(t.Context(), backup))
	create("later")
	fails(2)
	setEmbeddingPaused(t, db, true)
	require.Equal(t, 2, embeddingStatus(t, db).Pending)
	require.NoError(t, db.Restore(t.Context(), backup))
	require.Eventually(t, func() bool { return embeddingStatus(t, db).Pending == 1 }, 10*time.Second, 10*time.Millisecond)
	failing.fail.Store(false)
	setEmbeddingPaused(t, db, false)
	awaitEmbedded(t, db)
	require.Equal(t, 1, queue.Stats().Processed)
}

// With many failed nodes, as after an outage of the provider, the number waiting is there
// within the time that /nornicdb/embed/stats gives it, paused or not.
func TestStatusWithManyFailedNodes(t *testing.T) {
	const count = 20000
	db := openEmbeddingPauseDB(t, t.TempDir())
	queue := db.GetEmbedQueue()
	text := strings.Repeat("words ", 300)
	nodes := make([]*storage.Node, count)
	for i := range nodes {
		nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%06d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"content": text}}
	}
	require.NoError(t, db.GetStorage().BulkCreateNodes(t.Context(), nodes))
	queue.claimMu.Lock()
	queue.nodeRetries = make(map[storage.NodeID]*nodeEmbeddingRetry, count)
	for i := range nodes {
		id := storage.NodeID(fmt.Sprintf("nornic:n%06d", i))
		queue.nodeRetries[id] = &nodeEmbeddingRetry{retryAt: time.Now().Add(time.Hour), failures: 1}
		queue.markNodeEmbedded(id)
	}
	queue.claimMu.Unlock()
	fastest := func(paused bool) time.Duration {
		setEmbeddingPaused(t, db, paused)
		best := time.Hour
		for range 5 {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			began := time.Now()
			require.Equal(t, count, db.EmbedQueueMonitoringStats(ctx).Pending)
			best = min(best, time.Since(began))
			cancel()
		}
		return best
	}
	running, paused := fastest(false), fastest(true)
	t.Logf("%d failed nodes: %s, paused %s", count, running, paused)
	require.Less(t, paused, 3*running+5*time.Millisecond)
}

// The number waiting is asked again and again during an import, so its cost must not lie in
// copies of the IDs, neither with an idle queue nor with a node that waits for a retry.
func TestCountOfWaitingNodesCopiesNoID(t *testing.T) {
	const count = 5000
	db := openEmbeddingPauseDB(t, t.TempDir())
	setEmbeddingPaused(t, db, true)
	nodes := make([]*storage.Node, count)
	for i := range nodes {
		nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%06d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}}
	}
	require.NoError(t, db.GetStorage().BulkCreateNodes(t.Context(), nodes))
	queue := db.GetEmbedQueue()
	for _, failed := range []bool{false, true} {
		if failed {
			queue.claimMu.Lock()
			queue.nodeRetries = map[storage.NodeID]*nodeEmbeddingRetry{"nornic:n000000": {retryAt: time.Now().Add(time.Hour), failures: 1}}
			queue.claimMu.Unlock()
		}
		allocations := testing.AllocsPerRun(5, func() { require.Equal(t, count, db.PendingEmbeddingsCount()) })
		require.Less(t, allocations, count/5.0, "failed node: %t", failed)
	}
}

// A restore that fails has replaced nothing, so the queue keeps what it knows: the failed
// node, and the caller who has asked for a regeneration. A restore that succeeds replaces
// the main store only, and the queue keeps what it knows of a database with a store of its
// own.
func TestFailedRestoreAndOtherStoresKeepTheirNodes(t *testing.T) {
	db, manager := openTwoStores(t)
	queue := db.GetEmbedQueue()
	queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = time.Hour, time.Hour
	provider := &recordingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}, fails: "fails"}
	require.True(t, db.SetEmbedder(provider))
	for _, name := range []string{"own", "shared"} {
		store := storeOf(t, manager, name)
		createDoc(t, store, name+":failed", "fails")
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(name + ":again"), Labels: []string{"Doc"}, Properties: map[string]any{"content": "again " + name}, ChunkEmbeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}})
		require.NoError(t, err)
	}
	db.EmbedExisting(t.Context())
	require.Eventually(t, func() bool { return queue.Stats().Failed == 2 && queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
	setEmbeddingPaused(t, db, true)
	for _, name := range []string{"own", "shared"} {
		count, err := db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), name, permittingAuthority{})
		require.NoError(t, err)
		require.Equal(t, 1, count)
	}
	known := func() (failed, callers []string) {
		queue.claimMu.Lock()
		defer queue.claimMu.Unlock()
		for id := range queue.nodeRetries {
			failed = append(failed, string(id))
		}
		return failed, slices.Collect(maps.Keys(queue.callerJobs))
	}
	require.Error(t, db.Restore(t.Context(), filepath.Join(t.TempDir(), "no backup")))
	failed, callers := known()
	require.ElementsMatch(t, []string{"own:failed", "shared:failed"}, failed)
	require.ElementsMatch(t, []string{"own:again", "shared:again"}, callers)

	backup := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, db.Backup(t.Context(), backup))
	require.NoError(t, db.Restore(t.Context(), backup))
	failed, callers = known()
	require.Equal(t, []string{"own:failed"}, failed)
	require.Equal(t, []string{"own:again"}, callers)
	setEmbeddingPaused(t, db, false)
	require.Eventually(t, func() bool { return provider.sent("again own") == 1 }, 10*time.Second, time.Millisecond)
}

// A node that was embedded a moment ago is embedded again at once when its vectors are
// removed for that, by either way, and the nodes behind it do not wait.
func TestRegeneratedNodeHoldsUpNoOther(t *testing.T) {
	for way, regenerate := range map[string]func(t *testing.T, db *DB) (int, error){
		"clear": func(t *testing.T, db *DB) (int, error) { return db.ClearAllEmbeddings() },
		"caller": func(t *testing.T, db *DB) (int, error) {
			return db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), "nornic", permittingAuthority{})
		},
	} {
		t.Run(way, func(t *testing.T) {
			db := openEmbeddingPauseDB(t, t.TempDir())
			provider := &recordingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
			require.True(t, db.SetEmbedder(provider))
			create := func(id string) {
				_, err := db.CreateNodeWithID(t.Context(), id, []string{"Doc"}, map[string]any{"content": "text of " + id})
				require.NoError(t, err)
			}
			create("a")
			awaitEmbedded(t, db)
			setEmbeddingPaused(t, db, true)
			count, err := regenerate(t, db)
			require.NoError(t, err)
			require.Equal(t, 1, count)
			create("z")
			setEmbeddingPaused(t, db, false)
			require.Eventually(t, func() bool { return provider.sent("text of a") == 2 && provider.sent("text of z") == 1 }, 10*time.Second, time.Millisecond)
			awaitEmbedded(t, db)
		})
	}
}

// pausingAuthority pauses the server when the queue asks it, which is between the claim
// and the request.
type pausingAuthority struct{ pause func() }

func (a pausingAuthority) RevalidateEmbeddingJob(context.Context, []*storage.Node) error {
	a.pause()
	return nil
}

// A node that is claimed when the pause comes, but not sent yet, is handed back: its text
// stays here, it counts as waiting, and after the resume it is sent for the same caller.
func TestHandedBackNodeKeepsItsCaller(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	provider := &recordingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
	require.True(t, db.SetEmbedder(provider))
	_, err := db.GetStorage().CreateNode(t.Context(), &storage.Node{ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}, ChunkEmbeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}})
	require.NoError(t, err)
	queue := db.GetEmbedQueue()
	setEmbeddingPaused(t, db, true)
	var asked atomic.Int32
	_, err = db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), "nornic", pausingAuthority{func() {
		if asked.Add(1) == 2 { // the first time is for the regeneration itself
			db.embeddingPause.paused.Store(true)
		}
	}})
	require.NoError(t, err)
	setEmbeddingPaused(t, db, false)
	require.Eventually(t, func() bool { return asked.Load() >= 2 && queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
	require.Zero(t, provider.sent("text"))
	require.Equal(t, 1, embeddingStatus(t, db).Pending)
	require.EqualValues(t, 1, queue.callerJobCount.Load())
	setEmbeddingPaused(t, db, false)
	require.Eventually(t, func() bool { return provider.sent("text") == 1 }, 10*time.Second, time.Millisecond)
	awaitEmbedded(t, db)
	require.Zero(t, queue.callerJobCount.Load())
}

// A failed node that gets an excluded label before its next attempt is not sent again. It
// waits no more, and the queue keeps nothing of it.
func TestFailedNodeWithANewExcludedLabelIsNotSent(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	db.SetEmbeddingLabelPolicy("nornic", nil, []string{"Secret"})
	queue := db.GetEmbedQueue()
	queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = 50*time.Millisecond, 50*time.Millisecond
	provider := &recordingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}, fails: "text"}
	require.True(t, db.SetEmbedder(provider))
	_, err := db.CreateNodeWithID(t.Context(), "a", []string{"Doc"}, map[string]any{"content": "text"})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return queue.Stats().Failed > 0 }, 10*time.Second, time.Millisecond)
	setEmbeddingPaused(t, db, true)
	require.Eventually(t, func() bool { return queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
	_, err = db.ExecuteCypher(t.Context(), "MATCH (n:Doc) SET n:Secret", nil)
	require.NoError(t, err)
	provider.refuse("")
	sent := provider.sent("text")
	setEmbeddingPaused(t, db, false)
	awaitEmbedded(t, db)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, sent, provider.sent("text"))
	requireNothingKept(t, queue)
}
