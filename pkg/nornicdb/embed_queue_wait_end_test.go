package nornicdb

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func debouncedWorker(delay time.Duration) *EmbedWorker {
	return &EmbedWorker{trigger: make(chan struct{}, 1), config: &EmbedWorkerConfig{TriggerDebounceDelay: delay}}
}

// The wake-up waits for a pause of the writes, and twice that time at the longest. The
// clock is the one of the test, so the times are exact.
func TestWakeUpForWritesHasAnEnd(t *testing.T) {
	const delay = 2 * time.Second
	every := func(step, until time.Duration) (at []time.Duration) {
		for when := time.Duration(0); when < until; when += step {
			at = append(at, when)
		}
		return at
	}
	for _, test := range []struct {
		name   string
		delay  time.Duration
		writes []time.Duration
		woken  []time.Duration
	}{
		{"one write", delay, seconds(0), seconds(2)},
		{"ten writes in two seconds", delay, every(200*time.Millisecond, 2*time.Second), seconds(3.8)},
		{"two writes far apart", delay, seconds(0, 5), seconds(2, 7)},
		{"writes without a pause", delay, every(10*time.Millisecond, 9*time.Second), seconds(4, 8, 10.99)},
		{"a write just before the end", delay, seconds(0, 1.9, 3.7, 3.99), seconds(4, 5.99)},
		{"no delay", 0, seconds(0, 1), seconds(0, 1)},
		{"a delay that can't be doubled", math.MaxInt64/2 + 1, seconds(0, 1), nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				worker, start := debouncedWorker(test.delay), time.Now()
				var woken []time.Duration
				done := make(chan struct{})
				go func() {
					defer close(done)
					for end := time.After(time.Minute); ; {
						select {
						case <-worker.trigger:
							woken = append(woken, time.Since(start))
						case <-end:
							return
						}
					}
				}()
				for _, when := range test.writes {
					time.Sleep(when - time.Since(start))
					worker.Trigger()
				}
				<-done
				require.Equal(t, test.woken, woken)
				worker.Close()
			})
		})
	}
	t.Run("closed while writes go on", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			worker := debouncedWorker(delay)
			worker.Trigger()
			time.Sleep(time.Second)
			worker.Close()
			worker.Trigger()
			time.Sleep(time.Minute)
			require.Empty(t, worker.trigger)
		})
	})
}

// A wake-up that comes late does not make up for the ends it has missed: the next one counts
// from now.
func TestALateWakeUpCountsFromNow(t *testing.T) {
	const delay = time.Hour
	worker := debouncedWorker(delay)
	defer worker.Close()
	worker.Trigger()
	worker.triggerMu.Lock()
	worker.triggerDebounceTimer.Stop()
	now := time.Now()
	worker.lastWrite, worker.triggerEnd = now, now.Add(-10*delay) // it is due since long
	worker.armTriggerLocked(worker.generation(), delay)
	worker.triggerMu.Unlock()
	select {
	case <-worker.trigger:
	case <-time.After(20 * time.Second):
		t.Fatal("no wake-up")
	}
	worker.triggerMu.Lock()
	defer worker.triggerMu.Unlock()
	require.False(t, worker.triggerEnd.Before(now.Add(2*delay)), "the next end was due before it began")
	require.Equal(t, now.Add(delay), worker.triggerDue)
}

// A wake-up that a later write has replaced, but could not stop any more, does nothing.
func TestAReplacedWakeUpDoesNothing(t *testing.T) {
	worker := debouncedWorker(time.Hour)
	gen := worker.generation()
	worker.Trigger()
	worker.triggerMu.Lock()
	worker.triggerDebounceTimer.Stop()
	began := false
	for deadline := time.Now().Add(20 * time.Second); !began && time.Now().Before(deadline); {
		worker.lastWrite, worker.triggerEnd = time.Now(), time.Now() // due at once
		worker.armTriggerLocked(gen, time.Hour)
		time.Sleep(time.Millisecond)
		began = !worker.triggerDebounceTimer.Stop()
	}
	worker.triggerEnd = time.Now().Add(2 * time.Hour)
	worker.armTriggerLocked(gen, time.Hour)
	replacement := worker.triggerDebounceTimer
	worker.triggerMu.Unlock()
	require.True(t, began, "it has begun, and waits for the mutex")
	// The old one is over when only the replacement is left.
	require.Eventually(t, func() bool { return gen.Active() == 1 }, 20*time.Second, time.Millisecond)
	require.Empty(t, worker.trigger, "the replaced wake-up came")
	worker.triggerMu.Lock()
	require.Same(t, replacement, worker.triggerDebounceTimer)
	worker.triggerMu.Unlock()
	worker.Close()
}

// Writes wake the worker, and it looks at the nodes that wait. They start no scan of the
// stores and do not put the one by the clock off. Without writes nobody is woken.
func TestWritesStartNoScanAndPutNoneOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &scannedStore{}
		worker := scanWorker(t, store, 2, 10*time.Minute)
		for time.Since(store.started) < 25*time.Minute {
			worker.Enqueue("nornic:tick")
			time.Sleep(50 * time.Millisecond)
		}
		require.Equal(t, seconds(0.5, 600.5, 1200.5), store.scans())
		looks := store.looked()
		require.Greater(t, looks, 25*60/4, "the writes wake the worker every four seconds")
		require.Less(t, looks, 25*60, "and not for each of them")
		time.Sleep(10 * time.Second)
		looks = store.looked()
		time.Sleep(4 * time.Minute)
		require.Equal(t, looks, store.looked())
		worker.Close()
	})
}

// readCountingStore counts what the indexed look of a server does not do: a read of all nodes.
type readCountingStore struct {
	*idleCountingEngine
	reads chan struct{}
	looks atomic.Int64 // for a node that waits
}

func (s *readCountingStore) ReadPendingEmbeddingCount(ctx context.Context, accept func([]byte) bool) (int, error) {
	return storage.ReadPendingEmbeddingCount(ctx, s.Engine, accept)
}

func (s *readCountingStore) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(storage.NodeID) bool) (*storage.Node, error) {
	defer s.looks.Add(1)
	return storage.FindAdmittedEmbeddingCandidate(ctx, s.Engine, admits)
}

func (s *readCountingStore) StreamNodesWithOptions(ctx context.Context, options storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	s.reads <- struct{}{}
	return s.Engine.StreamNodesWithOptions(ctx, options, visit)
}

func (s *readCountingStore) AllNodes(ctx context.Context) ([]*storage.Node, error) {
	s.reads <- struct{}{}
	return s.Engine.AllNodes(ctx)
}

// New texts are embedded while others write without a pause, over a real store. Once the
// server has started, nothing reads all nodes for them.
func TestTextsAreEmbeddedBesideSteadyWrites(t *testing.T) {
	worker, idle := idleTestWorker(t, 2)
	store := &readCountingStore{idleCountingEngine: idle, reads: make(chan struct{}, 1000)}
	worker.storage = store
	worker.config.ScanInterval = time.Hour
	storage.UnwrapEngine(idle.Engine).(interface {
		SetEmbeddingLabelPolicy(string, []string, []string) bool
	}).SetEmbeddingLabelPolicy("", []string{"Doc"}, nil)
	worker.StartWorkers()
	awaitScan(t, worker)
	require.EqualValues(t, 1, store.refreshes.Load())
	require.Eventually(t, func() bool { return store.looks.Load() >= 2 }, 20*time.Second, time.Millisecond, "both workers find nothing and sleep")
	for len(store.reads) > 0 {
		<-store.reads // those of the start
	}
	worker.turns.mu.Lock()
	worker.turns.ended = time.Now().Add(-10 * minScanInterval)
	worker.turns.mu.Unlock()

	const tick = "tick"
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: tick, Labels: []string{"Tick"}})
	require.NoError(t, err)
	end, ended := make(chan struct{}), make(chan struct{})
	var written atomic.Int64
	go func() {
		defer close(ended)
		for {
			select {
			case <-end:
				return
			case <-time.After(time.Millisecond):
			}
			if err := store.UpdateNode(context.Background(), storage.NodeUpdateRequest{After: &storage.Node{ID: tick, Labels: []string{"Tick"}, Properties: map[string]any{}}}); err != nil {
				t.Errorf("a write beside the texts: %v", err)
				return
			}
			worker.Enqueue(tick)
			written.Add(1)
		}
	}()
	t.Cleanup(func() { close(end); <-ended })
	require.Eventually(t, func() bool { return written.Load() >= 10 }, 20*time.Second, time.Millisecond, "the writes beside the texts")
	require.Zero(t, worker.Stats().Processed)
	for i := range 5 {
		id := fmt.Sprintf("text-%d", i)
		idleTestCreate(t, store, id)
		worker.Enqueue(id)
	}
	require.Eventually(t, func() bool { return worker.Stats().Processed == 5 }, 10*time.Second, time.Millisecond, "the texts wait for the writes to end")
	before := written.Load()
	require.Eventually(t, func() bool { return written.Load() > before }, 20*time.Second, time.Millisecond, "the writes went on all the time")
	require.EqualValues(t, 1, store.refreshes.Load(), "a write started a scan")
	require.Empty(t, store.reads, "all nodes were read")
}

// A database is switched on while an import runs. The scan that follows can't see the texts of
// the transactions that are open then, and the next one by the clock is an hour away. All texts
// are sent, those of the import before, during and after the change too.
func TestADatabaseIsSwitchedOnDuringAnImport(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) { c.EmbeddingWorker.ScanInterval = time.Hour })
	provider := &textRecorder{staticTestEmbedder: staticTestEmbedder{dims: 8}}
	require.True(t, db.SetEmbedder(provider))
	db.SetDatabaseEmbeddingsEnabled("nornic", false)
	queue := db.GetEmbedQueue()
	awaitScan(t, queue)
	client := func() func(string) error {
		executor := cypher.NewStorageExecutor(db.GetStorage())
		executor.SetNodeMutatedCallback(queue.Enqueue)
		return func(statement string) error {
			_, err := executor.Execute(context.Background(), statement, nil)
			return err
		}
	}
	var texts []string
	open := make([]func(string) error, 5)
	for i := range open {
		open[i] = client()
		texts = append(texts, fmt.Sprintf("open-%d.", i))
		require.NoError(t, open[i]("BEGIN"))
		require.NoError(t, open[i](fmt.Sprintf("CREATE (:Doc {content: '%s'})", texts[i])))
	}
	var parts atomic.Int64
	end, ended := make(chan struct{}), make(chan error, 1)
	stop := sync.OnceFunc(func() { close(end) })
	t.Cleanup(stop)
	go func() {
		run := client()
		for {
			select {
			case <-end:
				ended <- nil
				return
			default:
			}
			if err := run(fmt.Sprintf("UNWIND range(1, 5) AS i CREATE (:Doc {content: 'import-%d-' + i + '.'})", parts.Load())); err != nil {
				ended <- err
				return
			}
			parts.Add(1)
		}
	}()
	more := func() {
		t.Helper()
		before := parts.Load()
		require.Eventually(t, func() bool { return parts.Load() >= before+5 }, 20*time.Second, time.Millisecond, "the import goes on")
	}
	more()
	require.Empty(t, provider.sentTexts(), "the database is switched off")
	db.SetDatabaseEmbeddingsEnabled("nornic", true)
	awaitScan(t, queue)
	for _, run := range open {
		require.NoError(t, run("COMMIT"))
	}
	more()
	stop()
	require.NoError(t, <-ended)
	for part := range parts.Load() {
		for i := range 5 {
			texts = append(texts, fmt.Sprintf("import-%d-%d.", part, i+1))
		}
	}
	require.Eventually(t, func() bool {
		sent := strings.Join(provider.sentTexts(), "\n")
		return !slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(sent, text) })
	}, 20*time.Second, 10*time.Millisecond, "a text was not sent")
}

// awaitScan returns when a scan has ended and none is asked for.
func awaitScan(t *testing.T, worker *EmbedWorker) {
	t.Helper()
	require.Eventually(t, func() bool {
		worker.turns.mu.Lock()
		defer worker.turns.mu.Unlock()
		return worker.turns.running == nil && !worker.turns.asked && !worker.turns.ended.IsZero()
	}, 20*time.Second, time.Millisecond, "the scan")
}

// A label list that changes nothing starts no scan, and one that changes the rule does.
func TestALabelListThatChangesNothingStartsNoScan(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) { c.EmbeddingWorker.ScanInterval = time.Hour })
	require.True(t, db.SetEmbedder(&staticTestEmbedder{dims: 8}))
	worker := db.GetEmbedQueue()
	scanned := func(labels ...string) time.Time {
		db.SetEmbeddingLabelPolicy("nornic", labels, nil)
		awaitScan(t, worker)
		worker.turns.mu.Lock()
		defer worker.turns.mu.Unlock()
		return worker.turns.ended
	}
	awaitScan(t, worker)
	first := scanned("Doc")
	for range 3 {
		require.Equal(t, first, scanned("Doc"))
	}
	require.NotEqual(t, first, scanned("Doc", "Note"))
}

// A node that was hidden when its turn came is embedded once it is shown again. Nothing else
// wakes the queue, and no scan runs.
func TestANodeThatIsShownAgainIsEmbedded(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) { c.EmbeddingWorker.ScanInterval = time.Hour })
	provider := &textRecorder{staticTestEmbedder: staticTestEmbedder{dims: 8}}
	require.True(t, db.SetEmbedder(provider))
	awaitScan(t, db.GetEmbedQueue())
	setEmbeddingPaused(t, db, true)
	idleTestCreate(t, db.GetStorage(), "hidden-text")
	hide := func(hidden bool) {
		require.NoError(t, db.GetStorage().(storage.ManualSuppressionEngine).SetManualSuppression(t.Context(), storage.StoredEntityNodeKind, "hidden-text", hidden))
	}
	hide(true)
	setEmbeddingPaused(t, db, false)
	require.Eventually(t, func() bool { return db.PendingEmbeddingsCount() == 0 }, 10*time.Second, time.Millisecond)
	awaitScan(t, db.GetEmbedQueue())
	require.False(t, provider.sent("hidden-text"))
	hide(false)
	require.Eventually(t, func() bool { return provider.sent("hidden-text") }, 10*time.Second, time.Millisecond)
}

// textRecorder is a provider that keeps the texts it was sent.
type textRecorder struct {
	staticTestEmbedder
	mu    sync.Mutex
	texts []string
}

func (r *textRecorder) Embed(ctx context.Context, text string) ([]float32, error) {
	r.mu.Lock()
	r.texts = append(r.texts, text)
	r.mu.Unlock()
	return r.staticTestEmbedder.Embed(ctx, text)
}

func (r *textRecorder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	r.mu.Lock()
	r.texts = append(r.texts, texts...)
	r.mu.Unlock()
	return r.staticTestEmbedder.EmbedBatch(ctx, texts)
}

func (r *textRecorder) sentTexts() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.texts)
}

func (r *textRecorder) sent(content string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.ContainsFunc(r.texts, func(text string) bool { return strings.Contains(text, content) })
}

// Every way in which a node comes to need a vector finds the worker by itself. Nothing else
// is written, the scan of the start is over, and the next by the clock is an hour away.
func TestEveryWayToATextIsEmbedded(t *testing.T) {
	run := func(t *testing.T, db *DB, statement string) {
		t.Helper()
		_, err := db.ExecuteCypher(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	client := func(t *testing.T, db *DB) func(string) {
		executor := cypher.NewStorageExecutor(db.GetStorage())
		executor.SetNodeMutatedCallback(db.GetEmbedQueue().Enqueue)
		return func(statement string) {
			t.Helper()
			_, err := executor.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
		}
	}
	var many []string
	for part := range 3 {
		for i := range 20 {
			many = append(many, fmt.Sprintf("%d-%d", part, i+1))
		}
	}
	slices.Sort(many)
	// Each way leaves the contents that have to be embedded at its end.
	ways := map[string]struct {
		before func(*testing.T, *DB) // embedded before the way begins
		write  func(*testing.T, *DB)
		want   []string
	}{
		"a node written": {nil, func(t *testing.T, db *DB) { run(t, db, "CREATE (:Doc {content: 'one'})") }, []string{"one"}},
		"a text rewritten": {
			func(t *testing.T, db *DB) { run(t, db, "CREATE (:Doc {content: 'the first text'})") },
			func(t *testing.T, db *DB) { run(t, db, "MATCH (n:Doc) SET n.content = 'the second text'") }, []string{"the second text"}},
		"a label that the rule names": {
			func(t *testing.T, db *DB) { run(t, db, "CREATE (:Note {content: 'one'})") },
			func(t *testing.T, db *DB) { run(t, db, "MATCH (n:Note) SET n:Doc") }, []string{"one"}},
		"a rule that names the label": {
			func(t *testing.T, db *DB) { run(t, db, "CREATE (:Note {content: 'one'}), (:Note {content: 'two'})") },
			func(t *testing.T, db *DB) { db.SetEmbeddingLabelPolicy("nornic", []string{"Doc", "Note"}, nil) }, []string{"one", "two"}},
		"many nodes in parts": {nil, func(t *testing.T, db *DB) {
			for part := range 3 {
				run(t, db, fmt.Sprintf("UNWIND range(1, 20) AS i CREATE (:Doc {content: '%d-' + i})", part))
			}
		}, many},
		"a backup read back": {nil, func(t *testing.T, db *DB) {
			data, err := json.Marshal(map[string]any{"nodes": []*storage.Node{{ID: "restored", Labels: []string{"Doc"}, Properties: map[string]any{"content": "one"}}}})
			require.NoError(t, err)
			file := filepath.Join(t.TempDir(), "backup.json")
			require.NoError(t, os.WriteFile(file, data, 0o600))
			require.NoError(t, db.Restore(t.Context(), file))
		}, []string{"one"}},
		"a transaction of a client": {nil, func(t *testing.T, db *DB) {
			do := client(t, db)
			do("BEGIN")
			do("CREATE (:Doc {content: 'one'})")
			do("CREATE (:Doc {content: 'two'})")
			do("COMMIT")
		}, []string{"one", "two"}},
		"a transaction across a change of the rule": {nil, func(t *testing.T, db *DB) {
			do := client(t, db)
			do("BEGIN")
			do("CREATE (:Note {content: 'one'})")
			db.SetEmbeddingLabelPolicy("nornic", []string{"Doc", "Note"}, nil)
			awaitScan(t, db.GetEmbedQueue())
			do("COMMIT")
		}, []string{"one"}},
		"a transaction across switching on": {
			func(t *testing.T, db *DB) { db.SetDatabaseEmbeddingsEnabled("nornic", false) },
			func(t *testing.T, db *DB) {
				do := client(t, db)
				do("BEGIN")
				do("CREATE (:Doc {content: 'one'})")
				db.SetDatabaseEmbeddingsEnabled("nornic", true)
				awaitScan(t, db.GetEmbedQueue())
				do("COMMIT")
			}, []string{"one"}},
	}
	// embedded returns the contents of the nodes with a vector of their present text.
	embedded := func(t *testing.T, db *DB) (with, without []string) {
		nodes, err := db.GetStorage().AllNodes(t.Context())
		require.NoError(t, err)
		for _, node := range nodes {
			content, _ := node.Properties["content"].(string)
			stored, err := db.GetStorage().GetNode(t.Context(), node.ID)
			require.NoError(t, err)
			if stored.HasChunkEmbeddings() {
				with = append(with, content)
			} else {
				without = append(without, content)
			}
		}
		slices.Sort(with)
		return with, without
	}
	for _, buffered := range []bool{false, true} {
		for name, way := range ways {
			t.Run(fmt.Sprintf("buffered=%v/%s", buffered, name), func(t *testing.T) {
				db := openEmbeddingPauseDB(t, t.TempDir(), func(config *Config) {
					config.Database.AsyncWritesEnabled = buffered
					config.Database.AsyncFlushInterval = 5 * time.Millisecond
					// Long enough for the buffer to be written before the wake-up (N152-1473).
					config.EmbeddingWorker.TriggerDebounceDelay = time.Second
					config.EmbeddingWorker.ScanInterval = time.Hour
					config.EmbeddingWorker.EligibleLabels = []string{"Doc"}
				})
				provider := &textRecorder{staticTestEmbedder: staticTestEmbedder{dims: 8}}
				require.True(t, db.SetEmbedder(provider))
				queue := db.GetEmbedQueue()
				awaitScan(t, queue)
				if way.before != nil {
					way.before(t, db)
					awaitWakeUps(t, queue)
				}
				if name == "a text rewritten" {
					with, _ := embedded(t, db)
					require.Equal(t, []string{"the first text"}, with)
				}
				scans := queue.turns.ended
				way.write(t, db)
				require.Eventually(t, func() bool {
					with, without := embedded(t, db)
					return len(without) == 0 && queue.Stats().Pending == 0 && slices.Equal(with, way.want)
				}, 20*time.Second, 10*time.Millisecond)
				for _, content := range way.want {
					require.True(t, provider.sent(content), "%q was not sent", content)
				}
				if !strings.Contains(name, "rule") && !strings.Contains(name, "switching") && !strings.Contains(name, "backup") {
					queue.turns.mu.Lock()
					defer queue.turns.mu.Unlock()
					require.Equal(t, scans, queue.turns.ended, "a write started a scan")
				}
			})
		}
	}
}

// A commit that could not correct its marks after a change of the rule asks for a scan. One
// that has set some wakes the worker.
func TestTheWorkerFollowsTheCorrectionsOfCommits(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(config *Config) { config.EmbeddingWorker.ScanInterval = time.Hour })
	db.embeddingMarksCorrected(false) // before there is a worker
	require.True(t, db.SetEmbedder(&staticTestEmbedder{dims: 8}))
	queue := db.GetEmbedQueue()
	awaitScan(t, queue)
	ended := func() time.Time {
		queue.turns.mu.Lock()
		defer queue.turns.mu.Unlock()
		return queue.turns.ended
	}
	first := ended()
	db.embeddingMarksCorrected(false)
	awaitWakeUps(t, queue)
	require.Equal(t, first, ended())
	db.embeddingMarksCorrected(true)
	require.Eventually(t, func() bool { return ended().After(first) }, 20*time.Second, time.Millisecond, "the scan")
}

// awaitWakeUps returns when the writes so far have had their wake-ups, and nothing waits.
func awaitWakeUps(t *testing.T, queue *EmbedWorker) {
	t.Helper()
	require.Eventually(t, func() bool {
		queue.triggerMu.Lock()
		quiet := queue.triggerDebounceTimer == nil && len(queue.trigger) == 0
		queue.triggerMu.Unlock()
		return quiet && queue.Stats().InFlight == 0 && queue.Stats().Pending == 0
	}, 15*time.Second, time.Millisecond)
	awaitScan(t, queue)
}

// What was written while no server ran, such as an import of the administrator, has no mark.
// The scan of the start finds it.
func TestNodesWrittenWithoutAServerAreEmbeddedAfterTheStart(t *testing.T) {
	dir := t.TempDir()
	config := plaintextTestConfig()
	db, err := Open(dir, config)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	store, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(dir))
	require.NoError(t, err)
	store.SetEmbeddingsEnabled(false)
	require.NoError(t, store.BulkCreateNodes(t.Context(), []*storage.Node{{ID: "nornic:imported", Labels: []string{"Doc"}, Properties: map[string]any{"content": "one"}}}))
	require.NoError(t, store.Close())
	db = openEmbeddingPauseDB(t, dir)
	require.True(t, db.SetEmbedder(&staticTestEmbedder{dims: 8}))
	require.Eventually(t, func() bool {
		node, err := db.GetStorage().GetNode(t.Context(), "imported")
		return err == nil && node.HasChunkEmbeddings()
	}, 15*time.Second, 10*time.Millisecond)
}
