package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// requireScan checks whether the last scan has failed and is asked for again.
func requireScan(t *testing.T, worker *EmbedWorker, failed bool) {
	t.Helper()
	worker.turns.mu.Lock()
	defer worker.turns.mu.Unlock()
	require.Equal(t, failed, worker.turns.failed)
	require.Equal(t, failed, worker.turns.asked)
}

// scannedStore is a store whose scans take a time, or fail. It has pending marks of nodes that
// are gone: each is a claim and a piece of work, and nothing is sent for it.
type scannedStore struct {
	storage.Engine
	started time.Time

	mu      sync.Mutex
	takes   time.Duration
	fail    error
	pending int
	open    int
	most    int // scans at the same time
	begins  []time.Duration
	looks   int    // for a node that waits
	begun   func() // at the begin of a scan
	claimed func() // at a look for a node that waits
	ended   func(error)
}

func (s *scannedStore) RefreshPendingEmbeddings(ctx context.Context) (int, error) {
	s.mu.Lock()
	s.open++
	s.most = max(s.most, s.open)
	s.begins = append(s.begins, time.Since(s.started))
	fail, takes, begun, ended := s.fail, s.takes, s.begun, s.ended
	s.mu.Unlock()
	if begun != nil {
		begun()
	}
	select {
	case <-ctx.Done():
		fail = ctx.Err()
	case <-time.After(takes):
	}
	s.mu.Lock()
	s.open--
	s.mu.Unlock()
	if ended != nil {
		ended(fail)
	}
	return 0, fail
}

func (s *scannedStore) RefreshPendingEmbeddingsIndex() int { panic("not the way of a scan") }

func (s *scannedStore) FindAdmittedEmbeddingCandidate(context.Context, func(storage.NodeID) bool) (*storage.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.looks++
	if s.claimed != nil {
		s.claimed()
	}
	if s.pending == 0 {
		return nil, nil
	}
	return &storage.Node{ID: "nornic:gone"}, nil
}

func (s *scannedStore) GetNode(context.Context, storage.NodeID) (*storage.Node, error) {
	return nil, storage.ErrNotFound
}

func (s *scannedStore) MarkNodeEmbedded(storage.EmbeddingMark) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = max(s.pending-1, 0)
	return true
}

func (s *scannedStore) ReadPendingEmbeddingCount(context.Context, func([]byte) bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pending, nil
}

func (s *scannedStore) StreamParkedEmbeddingFailures(context.Context, func(storage.NodeID, map[string]any) error) (int, error) {
	return 0, nil
}

func (s *scannedStore) set(change func()) {
	s.mu.Lock()
	change()
	s.mu.Unlock()
}

func (s *scannedStore) scans() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Duration(nil), s.begins...)
}

func (s *scannedStore) looked() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.looks
}

// scanWorker starts workers over store. Their first look comes after half a second.
func scanWorker(t *testing.T, store *scannedStore, workers int, interval time.Duration) *EmbedWorker {
	t.Helper()
	store.started = time.Now()
	config := DefaultEmbedWorkerConfig()
	config.NumWorkers, config.ScanInterval, config.DeferWorkerStart = workers, interval, true
	worker := NewEmbedWorker(newMockEmbedder(), store, config)
	t.Cleanup(worker.Close)
	worker.StartWorkers()
	return worker
}

func seconds(at ...float64) (times []time.Duration) {
	for _, second := range at {
		times = append(times, time.Duration(second*float64(time.Second)))
	}
	return times
}

// The next scan is due an interval after the end of the last one. A scan that takes longer
// than the interval leaves the worker its time, and so does one that fails each time.
func TestScansAreAnIntervalApart(t *testing.T) {
	failure := errors.New("the store can't be read")
	for name, test := range map[string]struct {
		takes, interval time.Duration
		fail            error
		want            []time.Duration
	}{
		"short scans":                  {time.Second, time.Minute, nil, seconds(0.5, 61.5, 122.5)},
		"longer than the interval":     {35 * time.Second, 30 * time.Second, nil, seconds(0.5, 65.5, 130.5)},
		"failing":                      {time.Second, 15 * time.Minute, failure, seconds(0.5, 31.5, 62.5, 93.5, 124.5)},
		"failing, long":                {40 * time.Second, 15 * time.Minute, failure, seconds(0.5, 70.5, 140.5)},
		"an interval below the lowest": {0, time.Millisecond, nil, seconds(0.5, 30.5, 60.5, 90.5, 120.5)},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &scannedStore{takes: test.takes, fail: test.fail}
				worker := scanWorker(t, store, 1, test.interval)
				time.Sleep(145 * time.Second)
				require.Equal(t, test.want, store.scans())
				worker.Close()
			})
		})
	}
}

// One scan runs at a time, whoever wants it. A request that comes during a scan is served
// after it: the scan can have passed the node already.
func TestARequestDuringAScanIsServedAfterIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &scannedStore{takes: 10 * time.Second}
		worker := scanWorker(t, store, 4, 15*time.Minute)
		time.Sleep(3 * time.Second) // the scan of the start runs
		for range 5 {
			worker.turns.ask()
			worker.signalAllWorkers()
			time.Sleep(time.Second)
		}
		time.Sleep(time.Minute)
		require.Equal(t, seconds(0.5, 10.5), store.scans())
		store.set(func() { require.Equal(t, 1, store.most) })

		// The clock and a request at the same time.
		time.Sleep(920500*time.Millisecond - time.Since(store.started))
		worker.turns.ask()
		worker.signalAllWorkers()
		time.Sleep(time.Second)
		worker.turns.ask()
		worker.signalAllWorkers()
		time.Sleep(time.Minute)
		require.Len(t, store.scans(), 4)
		store.set(func() { require.Equal(t, 1, store.most) })
		worker.Close()
	})
}

// After every end of a restore a scan is due, also after one that failed before it replaced
// anything, and also if there is always work that waits.
func TestTheEndOfARestoreAsksForAScan(t *testing.T) {
	for _, pending := range []int{0, math.MaxInt} {
		t.Run(fmt.Sprintf("pending=%d", pending), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &scannedStore{takes: time.Second, pending: pending}
				worker := scanWorker(t, store, 2, 15*time.Minute)
				time.Sleep(10 * time.Second)
				require.Equal(t, seconds(0.5), store.scans())
				release := worker.holdForRestore(time.Second)
				time.Sleep(10 * time.Second)
				require.Len(t, store.scans(), 1, "nothing is scanned while it is held")
				release()
				time.Sleep(10 * time.Second)
				require.Equal(t, seconds(0.5, 20), store.scans())
				worker.Close()
			})
		})
	}
}

// A worker that waits for the scan of another one asks again whether it may run. The restore
// has come while it waited, and another request for a scan as well.
func TestWaitingForAScanDoesNotOutliveAHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &scannedStore{takes: 10 * time.Second}
		worker := scanWorker(t, store, 4, 15*time.Minute)
		time.Sleep(time.Second) // one worker scans, three wait for it
		release := worker.holdForRestore(time.Second)
		worker.turns.ask()
		worker.signalAllWorkers()
		time.Sleep(time.Hour)
		require.Equal(t, seconds(0.5), store.scans())
		release()
		time.Sleep(time.Minute)
		require.Equal(t, []time.Duration{500 * time.Millisecond, time.Hour + time.Second}, store.scans())
		worker.Close()
	})
}

// within is what comes from a channel, or the end of the test.
func within[T any](t *testing.T, what string, from <-chan T) T {
	t.Helper()
	select {
	case value := <-from:
		return value
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen", what)
		panic("unreachable")
	}
}

// A claim that has waited for the lock of the queue asks the hold as well, and a restore waits
// for a claim that is being made.
func TestAHoldAndAClaimExcludeEachOther(t *testing.T) {
	entered, goOn := make(chan struct{}), make(chan struct{})
	free := sync.OnceFunc(func() { close(goOn) })
	defer free() // also if the test fails: the end of the worker waits for the claim
	var once sync.Once
	finished := false // under the mutex of the store
	store := &scannedStore{pending: 1}
	worker := newHeldTestWorker(t, store)
	store.claimed = func() {
		once.Do(func() { close(entered) })
		<-goOn
		finished = true
	}
	claim := make(chan struct{})
	go func() {
		defer close(claim)
		_, _ = worker.claimNextNode()
	}()
	within(t, "the claim", entered)
	held := make(chan func(), 1)
	go func() { held <- worker.holdForRestore(5 * time.Second) }()
	require.Eventually(t, worker.turns.held, 5*time.Second, time.Millisecond)
	select {
	case <-held:
		t.Fatal("the restore began beside a claim")
	case <-time.After(50 * time.Millisecond):
	}
	free()
	release := within(t, "the hold", held)
	store.set(func() { require.True(t, finished) })
	within(t, "the end of the claim", claim)

	store.set(func() { store.pending, store.claimed = 1, func() { t.Error("a node is claimed inside a hold") } })
	node, err := worker.claimNextNode()
	require.NoError(t, err)
	require.Nil(t, node)
	release()
}

// A reset starts as many workers as a start does, and none while that is held back.
func TestAResetStartsTheConfiguredWorkers(t *testing.T) {
	for _, test := range []struct {
		configured int
		heldBack   bool
		works      int32
	}{{0, false, 0}, {1, false, 1}, {3, false, 3}, {3, true, 0}} {
		t.Run(fmt.Sprintf("workers=%d/held back=%t", test.configured, test.heldBack), func(t *testing.T) {
			store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			store.SetEmbeddingsEnabled(true)
			config := DefaultEmbedWorkerConfig()
			config.NumWorkers, config.DeferWorkerStart, config.EmbedBatchSize, config.BatchDelay = test.configured, test.heldBack, 1, 0
			provider := newRecordingEmbedder()
			var at atomic.Int32 // the workers that are with the provider
			goOn := make(chan struct{})
			provider.answering = func([]string) error { at.Add(1); <-goOn; return nil }
			worker := NewEmbedWorker(provider, store, config)
			t.Cleanup(worker.Close)
			defer close(goOn)
			worker.Reset()
			for i := range 5 {
				idleTestCreate(t, store, fmt.Sprintf("db:%d", i))
			}
			worker.signalAllWorkers()
			require.Eventually(t, func() bool { return at.Load() >= test.works }, 10*time.Second, time.Millisecond)
			time.Sleep(time.Second)
			require.Equal(t, test.works, at.Load())
		})
	}
}

// A reset beside relationships that a search has embedded: they belong to no worker, so nobody
// waits for them. It is for the race detector.
func TestAResetBesideRelationships(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) { c.Memory.SearchRelationshipsEnabled = true })
	require.True(t, db.SetEmbedder(&staticTestEmbedder{dims: 8}))
	embedEdge := db.relationshipEmbedFunc(db.defaultDatabaseName())
	edge := &storage.Edge{ID: "r", Type: "CITES", Properties: map[string]any{"content": "text"}}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for range 75 {
			_, _ = embedEdge(context.Background(), edge)
		}
	}()
	for range 25 {
		require.NoError(t, db.ResetEmbedWorker())
		db.PendingEmbeddingsCount()
	}
	within(t, "the end of the relationships", ended)
	_, err := embedEdge(t.Context(), edge)
	require.NoError(t, err)
}

// heldDocuments is a provider that holds its answer.
type heldDocuments struct {
	*staticTestEmbedder
	asked, goOn chan struct{}
}

func (e heldDocuments) EmbedDocumentChunks(context.Context, string, int, int) (*embed.DocumentChunkResult, error) {
	close(e.asked)
	<-e.goOn
	return nil, context.Canceled
}

// A relationship whose call a reset has ended does not rest after it for the workers that came
// then.
func TestACallThatAResetEndsDoesNotRest(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) {
		c.Memory.SearchRelationshipsEnabled, c.EmbeddingWorker.BatchDelay = true, time.Minute
	})
	provider := heldDocuments{&staticTestEmbedder{dims: 8}, make(chan struct{}), make(chan struct{})}
	goOn := sync.OnceFunc(func() { close(provider.goOn) })
	defer goOn()
	require.True(t, db.SetEmbedder(provider))
	ended := make(chan error, 1)
	go func() {
		_, err := db.relationshipEmbedFunc(db.defaultDatabaseName())(context.Background(), &storage.Edge{ID: "r", Type: "CITES", Properties: map[string]any{"content": "text"}})
		ended <- err
	}()
	within(t, "the call", provider.asked)
	require.NoError(t, db.ResetEmbedWorker())
	goOn()
	require.ErrorIs(t, within(t, "the end of the call", ended), context.Canceled)
}

// heldTakes is a store that holds a claim before it takes a mark.
type heldTakes struct {
	*storage.BadgerEngine
	reached, goOn chan struct{}
	once          *sync.Once
}

func (s heldTakes) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(storage.NodeID) bool) (*storage.Node, error) {
	return storage.FindAdmittedEmbeddingCandidate(ctx, s.BadgerEngine, admits)
}

func (s heldTakes) MarkNodeEmbedded(seen storage.EmbeddingMark) bool {
	s.once.Do(func() { close(s.reached); <-s.goOn })
	return s.BadgerEngine.MarkNodeEmbedded(seen)
}

// A claim has read a node as hidden and takes its mark only after the rule was dropped that hid
// it. A database is switched on meanwhile, and the scan that this asks for comes behind that claim.
func TestAScanComesBehindTheClaimsBeforeIt(t *testing.T) {
	db := openEmbeddingPauseDB(t, t.TempDir(), func(c *Config) {
		c.Memory.DecayEnabled, c.EmbeddingWorker.NumWorkers, c.EmbeddingWorker.ScanInterval = true, 0, time.Hour
	})
	require.True(t, db.SetEmbedder(&staticTestEmbedder{dims: 8}))
	queue, disk, database := db.GetEmbedQueue(), unwrapToBadgerEngine(db.baseStorage), db.defaultDatabaseName()
	store := heldTakes{disk, make(chan struct{}), make(chan struct{}), new(sync.Once)}
	queue.storage = store
	schema := disk.GetSchemaForNamespace(database)
	require.NoError(t, schema.CreateDecayProfileBundle(knowledgepolicy.DecayProfileBundle{
		Name: "soon", Scope: knowledgepolicy.ScopeNode, Function: knowledgepolicy.DecayFunctionExponential, HalfLifeSeconds: 1,
		VisibilityThreshold: 0.1, ScoreFrom: knowledgepolicy.ScoreFromCreated, Enabled: true, DecayEnabled: true,
	}))
	require.NoError(t, schema.CreateDecayProfileBinding(knowledgepolicy.DecayProfileBinding{Name: "old", ProfileRef: "soon", TargetLabels: []string{"Old"}}))
	then := time.Now().Add(-72 * time.Hour)
	_, err := disk.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(database + ":old"), Labels: []string{"Old"}, Properties: map[string]any{"content": "text"}, CreatedAt: then, UpdatedAt: then})
	require.NoError(t, err)
	db.SetDatabaseEmbeddingsEnabled("other", false)
	queue.scanStores(scanBeforeWork)

	goOn := sync.OnceFunc(func() { close(store.goOn) })
	defer goOn()
	claimed, scanned := make(chan error, 1), make(chan struct{})
	go func() {
		_, err := queue.claimNextNode()
		claimed <- err
	}()
	within(t, "the claim", store.reached)
	require.NoError(t, schema.DropDecayProfile("old"))
	db.SetDatabaseEmbeddingsEnabled("other", true)
	go func() {
		defer close(scanned)
		queue.scanStores(scanBeforeWork)
	}()
	select {
	case <-scanned: // it has come before the claim
	case <-time.After(300 * time.Millisecond):
	}
	goOn()
	require.NoError(t, within(t, "the end of the claim", claimed))
	within(t, "the scan", scanned)
	require.Equal(t, 1, disk.PendingEmbeddingsCount())
}

// A reset begins with a scan, also after one that failed.
func TestAResetBeginsWithAScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &scannedStore{fail: errors.New("the store can't be read")}
		worker := scanWorker(t, store, 1, 15*time.Minute)
		time.Sleep(5 * time.Second)
		store.mu.Lock()
		store.fail = nil
		store.mu.Unlock()
		worker.Reset()
		time.Sleep(5 * time.Second)
		require.Equal(t, seconds(0.5, 5.5), store.scans())
		requireScan(t, worker, false)
		worker.Close()
	})
}
