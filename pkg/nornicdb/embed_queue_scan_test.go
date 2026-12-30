package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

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

func (s *scannedStore) MarkNodeEmbedded(storage.NodeID) {
	s.mu.Lock()
	s.pending = max(s.pending-1, 0)
	s.mu.Unlock()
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

// A claim that has waited for the lock of the queue asks the hold as well, and a restore waits
// for a claim that is being made.
func TestAHoldAndAClaimExcludeEachOther(t *testing.T) {
	entered, goOn := make(chan struct{}), make(chan struct{})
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
	<-entered
	held := make(chan func(), 1)
	go func() { held <- worker.holdForRestore(5 * time.Second) }()
	require.Eventually(t, worker.turns.held, 5*time.Second, time.Millisecond)
	select {
	case <-held:
		t.Fatal("the restore began beside a claim")
	case <-time.After(50 * time.Millisecond):
	}
	close(goOn)
	release := <-held
	store.set(func() { require.True(t, finished) })
	<-claim

	store.set(func() { store.pending, store.claimed = 1, func() { t.Error("a node is claimed inside a hold") } })
	node, err := worker.claimNextNode()
	require.NoError(t, err)
	require.Nil(t, node)
	release()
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
