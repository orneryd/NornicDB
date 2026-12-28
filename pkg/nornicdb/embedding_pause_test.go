package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txphase"
	"github.com/stretchr/testify/require"
)

func openEmbeddingPauseDB(t *testing.T, dir string, change ...func(*Config)) *DB {
	t.Helper()
	config := plaintextTestConfig()
	config.Memory.EmbeddingEnabled = true
	config.Memory.EmbeddingDimensions = 8
	config.Memory.DecayEnabled = false
	config.Memory.AutoLinksEnabled = false
	config.Database.AsyncWritesEnabled = false
	config.EmbeddingWorker.BatchDelay = 0
	config.EmbeddingWorker.TriggerDebounceDelay = 0
	for _, apply := range change {
		apply(config)
	}
	db, err := Open(dir, config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func embeddingStatus(t *testing.T, db *DB) cypher.EmbeddingStatus {
	t.Helper()
	status, err := db.EmbeddingStatus(t.Context())
	require.NoError(t, err)
	return status
}

func setEmbeddingPaused(t *testing.T, db *DB, paused bool) {
	t.Helper()
	status, err := db.SetEmbeddingPaused(t.Context(), paused)
	require.NoError(t, err)
	require.Equal(t, paused, status.Paused)
}

func awaitEmbedded(t *testing.T, db *DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, db.WaitForEmbeddings(ctx))
}

// stopFirstEmbedQueue removes the queue that Open made, so that SetEmbedder makes another.
// Open's warmup starts the workers; it must have finished.
func stopFirstEmbedQueue(t *testing.T, db *DB) {
	t.Helper()
	first := db.GetEmbedQueue()
	require.Eventually(t, func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return first.workersStarted
	}, 10*time.Second, 10*time.Millisecond)
	db.StopEmbedQueue()
}

// The pause holds across a restart, from before the first worker starts, and through
// provider loads and reloads and a new queue; the nodes written meanwhile stay pending
// and are embedded after the resume.
func TestEmbeddingPauseSurvivesRestartAndProviderReload(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db := openEmbeddingPauseDB(t, dir)
	require.False(t, embeddingStatus(t, db).Paused)
	setEmbeddingPaused(t, db, true)
	setEmbeddingPaused(t, db, true)
	require.True(t, db.GetEmbedQueue().Stats().Paused)
	require.NoError(t, db.Close())

	db = openEmbeddingPauseDB(t, dir)
	require.True(t, embeddingStatus(t, db).Paused, "the pause survives a restart")
	require.True(t, db.GetEmbedQueue().Stats().Paused, "the queue is created paused")

	embedder := &staticTestEmbedder{dims: 8}
	db.SetEmbedder(embedder)
	_, err := db.ExecuteCypher(ctx, "CREATE (:Doc {content: 'held during the pause'})", nil)
	require.NoError(t, err)
	db.SetEmbedder(&staticTestEmbedder{dims: 8}) // the provider is initialised again
	first := db.GetEmbedQueue()
	stopFirstEmbedQueue(t, db)
	db.SetEmbedder(embedder) // a new queue
	require.NotSame(t, first, db.GetEmbedQueue())
	require.True(t, db.GetEmbedQueue().Stats().Paused, "a new queue does not resume")
	db.GetEmbedQueue().TriggerImmediate()
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, cypher.EmbeddingStatus{Paused: true, Pending: 1}, embeddingStatus(t, db), "the node stays pending, neither embedded nor dropped")
	require.Zero(t, db.GetEmbedQueue().Stats().Processed)
	require.Zero(t, db.GetEmbedQueue().Stats().Failed)

	setEmbeddingPaused(t, db, false)
	awaitEmbedded(t, db)
	require.Equal(t, 1, db.GetEmbedQueue().Stats().Processed)
	require.NoError(t, db.Close())

	db = openEmbeddingPauseDB(t, dir)
	require.False(t, embeddingStatus(t, db).Paused, "the resume survives a restart too")
	require.False(t, db.GetEmbedQueue().Stats().Paused)
}

// Pausing works while automatic embedding is switched off, and holds when it is switched on.
func TestEmbeddingPauseWithoutEmbedQueue(t *testing.T) {
	dir := t.TempDir()
	db := openEmbeddingPauseDB(t, dir, func(c *Config) { c.Memory.EmbeddingEnabled = false })
	require.Nil(t, db.GetEmbedQueue())
	setEmbeddingPaused(t, db, true)
	require.NoError(t, db.Close())

	db = openEmbeddingPauseDB(t, dir)
	require.True(t, embeddingStatus(t, db).Paused)
	require.True(t, db.GetEmbedQueue().Stats().Paused)
}

// A state that can't be read counts as paused, and a resume replaces it.
func TestUnreadableEmbeddingPauseStartsPaused(t *testing.T) {
	dir := t.TempDir()
	db := openEmbeddingPauseDB(t, dir)
	setEmbeddingPaused(t, db, true)
	require.NoError(t, db.embeddingControlStorage().UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{
		ID: embeddingControlNodeID, Labels: []string{embeddingControlLabel}, Properties: map[string]any{"paused": "perhaps"},
	}}))
	require.NoError(t, db.Close())

	db = openEmbeddingPauseDB(t, dir)
	require.True(t, embeddingStatus(t, db).Paused)
	setEmbeddingPaused(t, db, false)
	require.NoError(t, db.Close())
	require.False(t, embeddingStatus(t, openEmbeddingPauseDB(t, dir)).Paused)
}

// A restore replaces the system database as well. The state in effect stays, then and at
// the next start, whichever one the backup holds.
func TestEmbeddingPauseStaysAsItIsAfterARestore(t *testing.T) {
	for _, paused := range []bool{true, false} {
		t.Run(fmt.Sprintf("paused=%t", paused), func(t *testing.T) {
			source := openEmbeddingPauseDB(t, t.TempDir())
			setEmbeddingPaused(t, source, !paused)
			_, err := source.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"content": "from the backup"})
			require.NoError(t, err)
			backup := filepath.Join(t.TempDir(), "native.backup")
			require.NoError(t, source.Backup(t.Context(), backup))

			dir := t.TempDir()
			db := openEmbeddingPauseDB(t, dir)
			setEmbeddingPaused(t, db, paused)
			db.SetEmbedder(&staticTestEmbedder{dims: 8})
			require.NoError(t, db.Restore(t.Context(), backup))
			require.Equal(t, paused, embeddingStatus(t, db).Paused)
			if paused {
				time.Sleep(1500 * time.Millisecond)
				require.Equal(t, 1, embeddingStatus(t, db).Pending, "the restored node waits")
				require.Zero(t, db.GetEmbedQueue().Stats().Processed)
			} else {
				awaitEmbedded(t, db)
			}
			require.NoError(t, db.Close())
			require.Equal(t, paused, embeddingStatus(t, openEmbeddingPauseDB(t, dir)).Paused)
		})
	}
}

// A restore is finished only with the state in effect. If that can't be stored, or the server
// stops before, no start takes over the state of the backup: the store counts as unfinished.
// After the answer the state is on disk, whatever happens then.
func TestRestoreIsFinishedWithTheStateInEffect(t *testing.T) {
	for _, paused := range []bool{true, false} {
		for _, buffered := range []bool{true, false} {
			for _, fails := range []bool{true, false} {
				t.Run(fmt.Sprintf("paused=%t/buffered=%t/fails=%t", paused, buffered, fails), func(t *testing.T) {
					writeBehind := func(c *Config) { c.Database.AsyncWritesEnabled = buffered }
					source := openEmbeddingPauseDB(t, t.TempDir())
					setEmbeddingPaused(t, source, !paused)
					if fails { // the backup brings a rule that the state in effect breaks
						system := source.embeddingControlStorage()
						_, err := system.CreateNode(t.Context(), &storage.Node{ID: "other", Labels: []string{embeddingControlLabel}, Properties: map[string]any{"paused": paused}})
						require.NoError(t, err)
						require.NoError(t, system.GetSchema().AddUniqueConstraint("one", embeddingControlLabel, "paused"))
					}
					backup := filepath.Join(t.TempDir(), "native.backup")
					require.NoError(t, source.Backup(t.Context(), backup))

					dir := t.TempDir()
					db := openEmbeddingPauseDB(t, dir, writeBehind)
					setEmbeddingPaused(t, db, paused)
					err := db.Restore(t.Context(), backup)
					if fails {
						require.ErrorContains(t, err, "store the pause of automatic embedding")
						require.NoError(t, db.Close())
						_, err = Open(dir, plaintextTestConfig())
						require.ErrorContains(t, err, "unfinished native restore")
						return
					}
					require.NoError(t, err)
					// The server is killed now: this is what it leaves.
					left := copyReplayOrderStore(t, dir)
					require.Equal(t, paused, embeddingStatus(t, openEmbeddingPauseDB(t, left, writeBehind)).Paused)
				})
			}
		}
	}
}

// Whoever pauses or resumes beside a restore does it before or after: the restore waits for one
// that has begun and replaces nothing before, and what is stored then is what is in effect.
func TestPauseBesideARestore(t *testing.T) {
	source := openEmbeddingPauseDB(t, t.TempDir())
	_, err := source.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"content": "from the backup"})
	require.NoError(t, err)
	backup := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, source.Backup(t.Context(), backup))

	db := openEmbeddingPauseDB(t, t.TempDir())
	live, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"content": "from before the restore"})
	require.NoError(t, err)
	db.embeddingPause.change.Lock() // somebody pauses, and is not through
	restored := make(chan error, 1)
	go func() { restored <- db.Restore(context.Background(), backup) }()
	early := false
	select {
	case err = <-restored:
		early = true
	case <-time.After(time.Second):
	}
	_, replaced := db.storage.GetNode(t.Context(), storage.NodeID(live.ID))
	stored := db.storeEmbeddingPause(t.Context(), true)
	db.embeddingPause.paused.Store(true)
	db.embeddingPause.change.Unlock()
	if !early {
		err = <-restored
	}
	require.NoError(t, errors.Join(stored, err))
	require.False(t, early, "the restore does not wait")
	require.NoError(t, replaced, "the restore has replaced the store already")
	paused, err := db.storedEmbeddingPause(t.Context())
	require.NoError(t, err)
	require.True(t, paused)
	require.Equal(t, cypher.EmbeddingStatus{Paused: true, Pending: 1}, embeddingStatus(t, db), "the backup is there")
}

// A JSON backup goes into the default database, so it does not reach the system database.
func TestEmbeddingPauseStaysAsItIsAfterAJSONRestore(t *testing.T) {
	for _, paused := range []bool{true, false} {
		data, err := convert.PropertyJSON.Marshal(map[string]any{"version": "2.0", "edges": []*storage.Edge{}, "nodes": []*storage.Node{
			{ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"content": "from the backup"}},
			{ID: "system:" + embeddingControlNodeID, Labels: []string{embeddingControlLabel}, Properties: map[string]any{"paused": !paused}},
		}})
		require.NoError(t, err)
		backup := filepath.Join(t.TempDir(), "backup.json")
		require.NoError(t, os.WriteFile(backup, data, 0o600))

		dir := t.TempDir()
		db := openEmbeddingPauseDB(t, dir)
		setEmbeddingPaused(t, db, paused)
		require.NoError(t, db.Restore(t.Context(), backup))
		_, err = db.GetNode(t.Context(), "a")
		require.NoError(t, err)
		require.Equal(t, paused, embeddingStatus(t, db).Paused)
		require.NoError(t, db.Close())
		require.Equal(t, paused, embeddingStatus(t, openEmbeddingPauseDB(t, dir)).Paused)
	}
}

// A long text enters the vector graph in steps while others get in between. A pause is
// one of them: it does not wait for the text, the text is finished, and the next node
// waits for the resume.
func TestEmbeddingPauseWhileALongTextIsSavedInSteps(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) {
		c.EmbeddingWorker.ChunkSize, c.EmbeddingWorker.ChunkSizeSet = 8, true
		c.EmbeddingWorker.ChunkOverlap, c.EmbeddingWorker.ChunkOverlapSet = 0, true
		c.EmbeddingWorker.NumWorkers = 1
	})
	saving, rest := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(rest) })
	t.Cleanup(finish)
	var once sync.Once
	require.NoError(t, storage.SubscribeEvents(db.GetBaseStorageForManager(), storage.EventHandlers{NodeWritten: func(notice storage.NodeWriteNotice) {
		if notice.EmbeddingOutcome {
			once.Do(func() { notice.AfterDelivery(func() { close(saving); <-rest }) })
		}
	}}))
	long, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"content": strings.Repeat("many words make a long text ", 400)})
	require.NoError(t, err)
	db.SetEmbedder(&staticTestEmbedder{dims: 8})
	fixtureowner.WaitForBarrier(t, saving, 20*time.Second, nil, "the long text was not embedded")
	next, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"content": "next"})
	require.NoError(t, err)

	paused := make(chan error, 1)
	go func() {
		_, err := db.SetEmbeddingPaused(t.Context(), true)
		paused <- err
	}()
	select {
	case err := <-paused:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the pause waits for the long text")
	}
	require.Equal(t, cypher.EmbeddingStatus{Paused: true, Pending: 2}, embeddingStatus(t, db), "the text is still in work")
	finish()
	require.Eventually(t, func() bool { return db.GetEmbedQueue().Stats().InFlight == 0 }, 10*time.Second, 5*time.Millisecond)
	vectors := func(id string) int {
		stored, err := db.GetStorage().GetNode(t.Context(), storage.NodeID(id))
		require.NoError(t, err)
		return len(stored.ChunkEmbeddings)
	}
	require.Greater(t, vectors(long.ID), 100, "all chunks of the text in work are stored")
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, cypher.EmbeddingStatus{Paused: true, Pending: 1}, embeddingStatus(t, db))
	require.Zero(t, vectors(next.ID))

	setEmbeddingPaused(t, db, false)
	awaitEmbedded(t, db)
	require.Equal(t, 1, vectors(next.ID))
}

// Databases with models of their own wait together, and each goes on with its own model.
func TestEmbeddingPauseHoldsDatabasesWithDifferentModels(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	models := map[string]*axisModel{"nornic": newAxisModel("one", 1), "second": newAxisModel("two", 2)}
	db.embedderFactory = func(_ context.Context, config *embed.Config) (embed.Embedder, error) {
		for _, model := range models {
			if model.name == config.Model {
				return model, nil
			}
		}
		return nil, fmt.Errorf("no model %s", config.Model)
	}
	db.SetDefaultEmbedConfig(&embed.Config{Provider: "ollama", Model: "shared", Dimensions: 8})
	db.SetEmbedConfigForDB(func(database string) (*embed.Config, error) {
		return &embed.Config{Provider: "ollama", Model: models[database].name, Dimensions: 8}, nil
	})
	setEmbeddingPaused(t, db, true)
	db.SetEmbedder(newAxisModel("shared", 0))
	stores := map[string]storage.Engine{"nornic": db.GetStorage(), "second": storage.NewNamespacedEngine(db.GetBaseStorageForManager(), "second")}
	for _, store := range stores {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: "doc", Labels: []string{"Doc"}, Properties: map[string]any{"content": "zephyrine text"}})
		require.NoError(t, err)
	}
	db.GetEmbedQueue().TriggerImmediate()
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, cypher.EmbeddingStatus{Paused: true, Pending: 2}, embeddingStatus(t, db), "the nodes of both databases count")
	for database, model := range models {
		require.Zero(t, model.asked.Load(), database)
	}

	setEmbeddingPaused(t, db, false)
	awaitEmbedded(t, db)
	for database, store := range stores {
		stored, err := store.GetNode(t.Context(), "doc")
		require.NoError(t, err)
		require.Equal(t, models[database].name, stored.EmbedMeta["embedding_model"], database)
	}
}

// The setting db.nornic.embedding.enabled switches one database off, the pause stops the
// whole server. A database is embedded only when neither holds, whichever goes first, and
// so are its relationships and its failed nodes. Nodes of a database that is switched off
// do not count as waiting: a resume would not embed them, and who waits for the number to
// become 0 would wait for ever. Once it is on again they count, also during the pause.
func TestEmbeddingPauseAndTheSettingOfADatabase(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) { c.Memory.SearchRelationshipsEnabled = true })
	model := newAxisModel("one", 1)
	require.True(t, db.SetEmbedder(model))
	first, second := db.GetStorage(), storage.NewNamespacedEngine(db.GetBaseStorageForManager(), "second")
	write := func(store storage.Engine, ids ...string) {
		for _, id := range ids {
			_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"content": "zephyrine " + id}})
			require.NoError(t, err)
		}
	}
	vectors := func(store storage.Engine, ids ...string) (count int) {
		for _, id := range ids {
			node, err := store.GetNode(t.Context(), storage.NodeID(id))
			require.NoError(t, err)
			count += len(node.ChunkEmbeddings)
		}
		return count
	}
	status := func(paused bool, pending int, why string) {
		t.Helper()
		want := cypher.EmbeddingStatus{Paused: paused, Pending: pending}
		require.Eventually(t, func() bool { return embeddingStatus(t, db) == want }, 10*time.Second, 10*time.Millisecond, why)
		time.Sleep(700 * time.Millisecond)
		require.Equal(t, want, embeddingStatus(t, db), why)
		require.Equal(t, pending, db.GetEmbedQueue().Stats().Pending)
	}

	setEmbeddingPaused(t, db, true)
	write(first, "a", "b")
	write(second, "before")
	status(true, 3, "all of them wait")
	db.SetDatabaseEmbeddingsEnabled("second", false)
	write(second, "c", "d")
	status(true, 2, "the second database does not wait for a resume")
	db.SetDatabaseEmbeddingsEnabled("second", true)
	status(true, 5, "both databases wait, with what was written while the second one was off")
	require.Zero(t, model.asked.Load())

	db.SetDatabaseEmbeddingsEnabled("second", false)
	setEmbeddingPaused(t, db, false)
	awaitEmbedded(t, db)
	status(false, 0, "nothing waits that would be embedded")
	require.Equal(t, 2, vectors(first, "a", "b"))
	require.Zero(t, vectors(second, "before", "c", "d"))

	db.SetDatabaseEmbeddingsEnabled("second", true)
	require.Eventually(t, func() bool { return vectors(second, "before", "c", "d") == 3 }, 10*time.Second, 10*time.Millisecond)
	status(false, 0, "all are embedded")

	// Relationships of a database.
	service, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
	require.NoError(t, err)
	setEmbeddingPaused(t, db, true)
	db.SetDatabaseEmbeddingsEnabled("nornic", false)
	require.NoError(t, first.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "CITES", Properties: map[string]any{"reason": "zephyrine bridge"}}))
	asked := model.asked.Load()
	setEmbeddingPaused(t, db, false)
	time.Sleep(700 * time.Millisecond)
	require.Equal(t, asked, model.asked.Load(), "the database is switched off")
	setEmbeddingPaused(t, db, true)
	db.SetDatabaseEmbeddingsEnabled("nornic", true)
	time.Sleep(700 * time.Millisecond)
	require.Equal(t, asked, model.asked.Load(), "the server is paused")
	setEmbeddingPaused(t, db, false)
	require.Eventually(t, func() bool { return service.RelationshipEmbeddingCount() == 1 }, 10*time.Second, 10*time.Millisecond)
	db.SetDatabaseEmbeddingsEnabled("nornic", false)
	require.NoError(t, first.CreateEdge(t.Context(), &storage.Edge{ID: "r2", StartNode: "b", EndNode: "a", Type: "CITES", Properties: map[string]any{"reason": "zephyrine river"}}))
	time.Sleep(300 * time.Millisecond)
	db.SetDatabaseEmbeddingsEnabled("nornic", true)
	require.Eventually(t, func() bool { return service.RelationshipEmbeddingCount() == 2 }, 10*time.Second, 10*time.Millisecond, "switching the database on does not wait for the next write")
}

// A node whose embedding has failed is not tried again while its database is switched
// off, whichever of the two callers of newEmbedQueue has made the queue.
func TestSwitchedOffDatabaseKeepsItsFailedNodesWaiting(t *testing.T) {
	for name, stopFirst := range map[string]bool{"made by Open": false, "made by SetEmbedder": true} {
		t.Run(name, func(t *testing.T) {
			db := openEmbeddingPauseDB(t, t.TempDir())
			config := db.GetEmbedQueue().config
			if stopFirst {
				stopFirstEmbedQueue(t, db)
				config = db.embedWorkerConfig
			}
			config.ProviderRetryBackoff, config.ProviderRetryBackoffMax = 300*time.Millisecond, 300*time.Millisecond
			failing := &failingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
			failing.fail.Store(true)
			require.True(t, db.SetEmbedder(failing))
			queue := db.GetEmbedQueue()
			_, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"content": "fails first"})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return queue.Stats().Failed == 1 }, 10*time.Second, time.Millisecond)
			db.SetDatabaseEmbeddingsEnabled("nornic", false)
			time.Sleep(1200 * time.Millisecond)
			require.Equal(t, 1, queue.Stats().Failed)
			failing.fail.Store(false)
			db.SetDatabaseEmbeddingsEnabled("nornic", true)
			require.Eventually(t, func() bool { return queue.Stats().Processed == 1 }, 10*time.Second, time.Millisecond)
		})
	}
}

// Switching a database on starts a scan for its nodes. A resume that comes while the scan
// runs changes a node of the system database; it must not cost the scan its result.
func TestResumeSoonAfterADatabaseIsSwitchedOn(t *testing.T) {
	const count = 10000
	db := openEmbeddingPauseDB(t, t.TempDir())
	require.True(t, db.SetEmbedder(&staticTestEmbedder{dims: 8}))
	for _, delay := range []time.Duration{0, 20 * time.Millisecond, 60 * time.Millisecond, 120 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			name := "after" + delay.String()
			db.SetDatabaseEmbeddingsEnabled(name, false)
			nodes := make([]*storage.Node, count)
			for i := range nodes {
				nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%05d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}}
			}
			require.NoError(t, storage.NewNamespacedEngine(db.GetBaseStorageForManager(), name).BulkCreateNodes(t.Context(), nodes))
			setEmbeddingPaused(t, db, true)
			require.Zero(t, embeddingStatus(t, db).Pending)
			before := db.GetEmbedQueue().Stats().Processed
			db.SetDatabaseEmbeddingsEnabled(name, true)
			time.Sleep(delay)
			setEmbeddingPaused(t, db, false)
			require.Eventually(t, func() bool {
				done := db.GetEmbedQueue().Stats().Processed - before
				return done > 0 && embeddingStatus(t, db).Pending+done >= count
			}, 20*time.Second, 50*time.Millisecond, "all nodes wait or are embedded")
			db.SetDatabaseEmbeddingsEnabled(name, false)
			require.Eventually(t, func() bool { return embeddingStatus(t, db).Pending == 0 }, 10*time.Second, 50*time.Millisecond)
		})
	}
}

// A database is switched on during the pause while requests need the store. The scan for
// its nodes waits for them, and not for the resume.
func TestEmbeddingPauseCountsADatabaseSwitchedOnUnderLoad(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	var load atomic.Bool
	db.SetEmbedQueueShouldYield(load.Load)
	require.True(t, db.SetEmbedder(&staticTestEmbedder{dims: 8}))
	db.SetDatabaseEmbeddingsEnabled("second", false)
	for i := range 3 {
		_, err := storage.NewNamespacedEngine(db.GetBaseStorageForManager(), "second").CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("n", i)), Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}})
		require.NoError(t, err)
	}
	setEmbeddingPaused(t, db, true)
	load.Store(true)
	db.SetDatabaseEmbeddingsEnabled("second", true)
	time.Sleep(300 * time.Millisecond)
	require.Zero(t, embeddingStatus(t, db).Pending)
	load.Store(false)
	require.Eventually(t, func() bool { return embeddingStatus(t, db).Pending == 3 }, 10*time.Second, 10*time.Millisecond)
	require.Zero(t, db.GetEmbedQueue().Stats().Processed)
}

// Failed nodes that are deleted during the pause do not wait any more.
func TestEmbeddingPauseDoesNotCountDeletedFailedNodes(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	failing := &failingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
	failing.fail.Store(true)
	require.True(t, db.SetEmbedder(failing))
	for i := range 5 {
		_, err := db.CreateNodeWithID(t.Context(), fmt.Sprint("n", i), []string{"Doc"}, map[string]any{"content": fmt.Sprint("fails ", i)})
		require.NoError(t, err)
	}
	queue := db.GetEmbedQueue()
	require.Eventually(t, func() bool { return queue.Stats().Failed >= 5 && queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
	setEmbeddingPaused(t, db, true)
	require.Eventually(t, func() bool { return queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
	require.Equal(t, 5, embeddingStatus(t, db).Pending)
	require.NoError(t, db.DeleteNode(t.Context(), "n0"))
	require.Equal(t, 4, embeddingStatus(t, db).Pending)
	_, err := db.ExecuteCypher(t.Context(), "MATCH (n:Doc) WHERE n.content <> 'fails 1' DETACH DELETE n", nil)
	require.NoError(t, err)
	require.Equal(t, 1, embeddingStatus(t, db).Pending)
	failing.fail.Store(false)
	setEmbeddingPaused(t, db, false)
	awaitEmbedded(t, db)
	require.Equal(t, 1, queue.Stats().Processed)
}

// Relationships wait as well, also after a restart. Those embedded before are found all
// the same, with questions that the paused server embeds.
func TestEmbeddingPauseHoldsRelationships(t *testing.T) {
	dir := t.TempDir()
	model := newAxisModel("one", 1)
	open := func() (*DB, *search.Service) {
		db := openEmbeddingPauseDB(t, dir, func(c *Config) {
			c.Database.PersistSearchIndexes = true
			c.Memory.SearchRelationshipsEnabled = true
		})
		db.SetEmbedder(model)
		service, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
		require.NoError(t, err)
		return db, service
	}
	write := func(db *DB, reason string) {
		_, err := db.ExecuteCypher(t.Context(), "CREATE (:Doc)-[:CITES {reason: $reason}]->(:Doc)", map[string]any{"reason": "zephyrine " + reason})
		require.NoError(t, err)
	}
	embedded := func(service *search.Service, want int) func() bool {
		return func() bool { return service.RelationshipEmbeddingCount() == want }
	}

	db, service := open()
	write(db, "before the pause")
	require.Eventually(t, embedded(service, 1), 10*time.Second, 10*time.Millisecond)
	setEmbeddingPaused(t, db, true)
	asked := model.asked.Load()
	write(db, "during the pause")
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, asked, model.asked.Load())
	require.Equal(t, 1, service.RelationshipEmbeddingCount())
	require.NoError(t, db.Close())

	db, service = open()
	require.Eventually(t, embedded(service, 1), 10*time.Second, 10*time.Millisecond, "the saved vector counts while paused")
	similarity, found := askRelationships(t, db, service)
	require.True(t, found)
	require.InDelta(t, 1, similarity, 1e-6)
	time.Sleep(1500 * time.Millisecond)
	require.Equal(t, asked, model.asked.Load(), "nothing is embedded after the restart")

	setEmbeddingPaused(t, db, false)
	require.Eventually(t, embedded(service, 2), 10*time.Second, 10*time.Millisecond, "the resume does not wait for the next retry")
}

type administrationCounter struct{ changes int }

func (c *administrationCounter) ObserveAdministration() { c.changes++ }

// The owner of the state reports a change to the statement or request that made it, and
// only if something has changed.
func TestEmbeddingPauseReportsAcceptedChanges(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	counter := &administrationCounter{}
	ctx := context.WithValue(t.Context(), txphase.AdministrationKey{}, counter)
	for i, step := range []struct {
		paused bool
		want   int
	}{{false, 0}, {true, 1}, {true, 1}, {false, 2}, {false, 2}} {
		_, err := db.SetEmbeddingPaused(ctx, step.paused)
		require.NoError(t, err)
		_, err = db.EmbeddingStatus(ctx)
		require.NoError(t, err)
		require.Equal(t, step.want, counter.changes, "step %d", i)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := db.SetEmbeddingPaused(cancelled, true)
	require.Error(t, err)
	require.Equal(t, 2, counter.changes)
	require.False(t, embeddingStatus(t, db).Paused, "what could not be stored is not in effect")
}

type administrationObserver func()

func (observe administrationObserver) ObserveAdministration() { observe() }

// Whoever is told of a pause may ask the database something. A restore that has begun meanwhile
// has the database locked, so it must not have to wait for the pause as well.
func TestObserverOfAPauseAsksTheDatabaseBesideARestore(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	backup := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, db.Backup(t.Context(), backup))
	restored, answered := make(chan error, 1), make(chan struct{})
	told := false
	ctx := context.WithValue(t.Context(), txphase.AdministrationKey{}, administrationObserver(func() {
		go func() { restored <- db.Restore(context.Background(), backup) }()
		time.Sleep(time.Second) // the restore has the database, or is through
		go func() {
			_, _ = db.WALPendingBytes()
			close(answered)
		}()
		select {
		case <-answered:
			told = true
		case <-time.After(10 * time.Second):
		}
	}))
	_, err := db.SetEmbeddingPaused(ctx, true)
	require.NoError(t, err)
	require.NoError(t, <-restored)
	<-answered
	require.True(t, told, "the observer waits for the restore, and the restore for the pause")
	require.True(t, embeddingStatus(t, db).Paused)
}

// Each server of a cluster embeds its own copy of the data, also a standby, which takes
// no writes. So each is paused by itself.
func TestEmbeddingPauseOnAStandby(t *testing.T) {
	dir := t.TempDir()
	startupClusterEnv(t, "ha_standby", dir)
	t.Setenv("NORNICDB_CLUSTER_HA_ROLE", "standby")
	db := openEmbeddingPauseDB(t, dir)
	_, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"content": "refused"})
	require.ErrorIs(t, err, replication.ErrStandbyMode)
	setEmbeddingPaused(t, db, true)
	require.NoError(t, db.Close())

	db = openEmbeddingPauseDB(t, dir)
	require.True(t, embeddingStatus(t, db).Paused)
	setEmbeddingPaused(t, db, false)
}

// A native backup or restore holds db.mu while statements run, so the calls must not
// need it.
func TestEmbeddingControlWhileTheDatabaseIsLocked(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir())
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, query := range []string{"CALL apoc.embedding.status()", "CALL apoc.embedding.pause()", "CALL apoc.embedding.resume()"} {
		done := make(chan error, 1)
		go func() {
			_, err := db.Cypher(t.Context(), query, nil)
			done <- err
		}()
		select {
		case err := <-done:
			require.NoError(t, err, query)
		case <-time.After(10 * time.Second):
			t.Fatalf("%s waits for db.mu", query)
		}
	}
}

// StopEmbedQueue takes the queue away while a status is read. The DB holds only a queue:
// Open's background goroutines would order the two sides through shared locks and hide a
// race from the detector.
func TestEmbeddingStatusRacesQueueStop(t *testing.T) {
	engine := &idleCountingEngine{Engine: openEmbeddingPauseDB(t, t.TempDir()).GetStorage()}
	db := &DB{baseStorage: engine, embedQueue: NewEmbedQueue(nil, engine, &EmbedWorkerConfig{NumWorkers: 1, DeferWorkerStart: true})}
	var stop atomic.Bool
	started, done := make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := db.EmbeddingStatus(context.Background())
		close(started)
		for err == nil && !stop.Load() {
			_, err = db.EmbeddingStatus(context.Background())
		}
		done <- err
	}()
	<-started
	time.Sleep(20 * time.Millisecond)
	db.StopEmbedQueue()
	time.Sleep(20 * time.Millisecond)
	stop.Store(true)
	require.NoError(t, <-done)
}

// A plugin that offers a procedure under one of these names is refused as a whole, so it
// neither replaces the built-in one nor leaves others of its own behind.
func TestPluginCannotReplaceEmbeddingControl(t *testing.T) {
	cypher.ClearUserProcedures()
	t.Cleanup(cypher.ClearUserProcedures)
	handler := func(context.Context, string, []interface{}) (*cypher.ExecuteResult, error) {
		t.Error("the plugin's handler ran")
		return &cypher.ExecuteResult{}, nil
	}
	err := registerPluginProcedures([]PluginProcedure{{Name: "embedpause.other", Handler: handler}, {Name: "apoc.embedding.pause", Mode: "READ", Handler: handler}})
	require.ErrorContains(t, err, "is built in and cannot be replaced")
	for _, procedure := range cypher.ListRegisteredProcedures() {
		require.NotEqual(t, "embedpause.other", procedure.Name)
	}
	db := openEmbeddingPauseDB(t, t.TempDir())
	_, err = db.ExecuteCypher(t.Context(), "CALL apoc.embedding.pause()", nil)
	require.NoError(t, err)
	require.True(t, embeddingStatus(t, db).Paused)
}
