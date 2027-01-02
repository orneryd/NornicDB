package nornicdb

import (
	"errors"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// turnsModel is what a test knows about the workers from outside: who holds them, and which
// request for a scan is open.
type turnsModel struct {
	t       *testing.T
	seed    int64
	trace   []string
	held    atomic.Int32
	paused  atomic.Bool
	pressed atomic.Bool
	asked   atomic.Bool // a scan, and none has begun since. One that failed is asked for again.
	looks   atomic.Int64
}

func (m *turnsModel) wrong(what string) {
	m.t.Errorf("seed %d: %s\nsteps: %v", m.seed, what, m.trace)
}

// The workers obey one state, in whatever order a restore, an administrator's pause, the
// clients, requests for a scan, failures and the clock come: one scan at a time, none and no
// claim inside a hold, none beside pressure, in a pause only one that was asked for, no
// request lost, no worker that looks without a pause, and every wait ends.
//
// The clock is the one of the test, and it stands still while anything can run. So the model
// knows the state exactly when a scan begins. A worker that looks without a pause stops the
// clock for good; the guard outside ends the test then.
func TestWorkersObeyOneState(t *testing.T) {
	guard := time.AfterFunc(3*time.Minute, func() { panic("the clock of the test stands still: a worker looks without a pause") })
	defer guard.Stop()
	for _, workers := range []int{1, 2, 4} {
		for seed := range int64(150) {
			t.Run(fmt.Sprintf("workers=%d/seed=%d", workers, seed), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { runTurnsModel(t, workers, seed) })
			})
		}
	}
}

func runTurnsModel(t *testing.T, workers int, seed int64) {
	random := rand.New(rand.NewSource(seed))
	m := &turnsModel{t: t, seed: seed}
	m.asked.Store(true)
	store := &scannedStore{started: time.Now(), takes: time.Second}
	store.begun = func() {
		switch {
		case m.held.Load() > 0:
			m.wrong("a scan began inside a hold")
		case m.pressed.Load():
			m.wrong("a scan began while clients come first")
		case m.paused.Load() && !m.asked.Load():
			m.wrong("a scan that nobody has asked for began in an administrator's pause")
		}
		m.asked.Store(false)
	}
	store.ended = func(err error) {
		if err != nil {
			m.asked.Store(true)
		}
	}
	store.claimed = func() {
		switch {
		case m.held.Load() > 0:
			m.wrong("a node was claimed inside a hold")
		case m.paused.Load():
			m.wrong("a node was claimed in an administrator's pause")
		}
	}
	config := DefaultEmbedWorkerConfig()
	config.NumWorkers, config.DeferWorkerStart, config.Paused = workers, true, m.paused.Load
	config.ScanInterval = []time.Duration{time.Minute, 15 * time.Minute}[random.Intn(2)]
	worker := NewEmbedWorker(newMockEmbedder(), store, config)
	worker.SetShouldYield(func() bool { m.looks.Add(1); return m.pressed.Load() })
	worker.StartWorkers()

	var releases []func()
	release := func() {
		m.held.Add(-1)
		m.asked.Store(true)
		releases[len(releases)-1]()
		releases = releases[:len(releases)-1]
	}
	steps := []struct {
		name string
		do   func()
	}{
		{"hold", func() {
			releases = append(releases, worker.holdForRestore(time.Second))
			m.held.Add(1)
		}},
		{"release", func() {
			if len(releases) > 0 {
				release()
			}
		}},
		{"pause", func() { m.paused.Store(!m.paused.Load()); worker.pauseChanged() }},
		{"pressure", func() { m.pressed.Store(!m.pressed.Load()) }}, // nobody tells the workers
		{"ask", func() { m.asked.Store(true); worker.turns.ask(); worker.signalAllWorkers() }},
		{"write", func() { store.set(func() { store.pending += 1 + random.Intn(3) }); worker.signalTrigger() }},
		{"a write to nothing", worker.signalTrigger},
		{"manual", func() { m.asked.Store(true); worker.TriggerImmediate() }},
		{"scans fail", func() { store.set(func() { store.fail = errors.New("the store can't be read") }) }},
		{"scans succeed", func() { store.set(func() { store.fail = nil }) }},
		{"scans take longer", func() {
			store.set(func() { store.takes = time.Duration(random.Intn(50)) * time.Second })
		}},
		{"reset", func() {
			if len(releases) == 0 { // a restore and a reset exclude each other outside the queue
				worker.Reset()
				m.asked.Store(true)
			}
		}},
	}
	waits := []time.Duration{0, time.Millisecond, 400 * time.Millisecond, time.Second, 7 * time.Second, 31 * time.Second, 2 * time.Minute, 16 * time.Minute}
	for range 60 {
		step, wait := steps[random.Intn(len(steps))], waits[random.Intn(len(waits))]
		m.trace = append(m.trace, fmt.Sprintf("%s, then %v", step.name, wait))
		step.do()
		synctest.Wait()
		looks := m.looks.Load()
		time.Sleep(wait)
		synctest.Wait()
		// A worker looks a few times in each round: once a second beside pressure, else when a
		// scan or a piece of work ends, and 50 ms lie between two pieces of work.
		if made, most := m.looks.Load()-looks, int64(workers)*(100+120*int64(wait/time.Second)); made > most {
			m.wrong(fmt.Sprintf("%d looks in %v, more than %d", made, wait, most))
		}
		if t.Failed() {
			break
		}
	}

	// Everything lets go. What was asked for comes now, and nothing waits any more.
	m.trace = append(m.trace, "the end")
	for len(releases) > 0 {
		release()
	}
	m.pressed.Store(false)
	m.paused.Store(false)
	store.set(func() { store.fail, store.takes = nil, 0 })
	worker.pauseChanged()
	time.Sleep(3 * time.Minute) // a scan that runs, one that has failed, and the next
	synctest.Wait()
	if m.asked.Load() {
		m.wrong("a request for a scan was lost")
	}
	store.set(func() {
		require.LessOrEqual(t, store.most, 1, "seed %d: scans at the same time", seed)
		require.Zero(t, store.pending, "seed %d: work is left", seed)
		require.Zero(t, store.open)
	})
	// A quiet worker is woken by nobody but the clock.
	looks := m.looks.Load()
	time.Sleep(time.Hour)
	synctest.Wait()
	require.Less(t, m.looks.Load()-looks, int64(workers)*61*20)
	worker.Close()
}
