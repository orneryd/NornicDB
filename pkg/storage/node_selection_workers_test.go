package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// sharedSelection is a store and a selection large enough for helpers, on a
// process that may run eight goroutines at once.
func sharedSelection(t *testing.T) (*BadgerEngine, *NamespacedEngine, NodeSelection) {
	t.Helper()
	procs := runtime.GOMAXPROCS(8)
	nodeSelectionHelpers.due = func() bool { return false }
	t.Cleanup(func() { runtime.GOMAXPROCS(procs); nodeSelectionHelpers.due = nil })
	engine := createTestBadgerEngine(t)
	database := NewNamespacedEngine(engine, "docs")
	const stored = 12000
	selectionNodes(t, database, stored)
	selection := NodeSelection{Properties: []string{"short"}}
	for index := 0; index < stored; index += 2 {
		selection.IDs = append(selection.IDs, NodeID(fmt.Sprintf("n%d", (index*7919)%stored)))
	}
	return engine, database, selection
}

// A large selection is shared out, yet its visitor is never called twice at once
// and gets each node once. The visitor's state here has no lock: the race
// detector would report a call from a helper.
func TestLargeNodeSelectionIsShared(t *testing.T) {
	engine, database, selection := sharedSelection(t)
	for name, change := range map[string]func(*NodeSelection){
		"properties":  func(*NodeSelection) {},
		"presence":    func(selection *NodeSelection) { selection.Presence = true },
		"whole nodes": func(selection *NodeSelection) { selection.Properties = nil },
	} {
		t.Run(name, func(t *testing.T) {
			selection := selection
			change(&selection)
			engine.nodeBodyCacheMu.Lock()
			clear(engine.nodeBodyCache)
			engine.nodeBodyCacheLRU.Init()
			engine.nodeBodyCacheMu.Unlock()
			visits, helped := make([]int, len(selection.IDs)), int64(0)
			require.NoError(t, database.ReadNodeSelection(t.Context(), selection, func(position int, node *Node) error {
				visits[position]++
				helped = max(helped, nodeSelectionHelpers.busy.Load())
				if !selection.Presence && node.ID != selection.IDs[position] {
					return ErrInvalidID
				}
				return nil
			}))
			for position, count := range visits {
				require.Equal(t, 1, count, "position %d", position)
			}
			require.Equal(t, int64(4), helped, "helpers: half as many as may run at once")
			require.Zero(t, nodeSelectionHelpers.busy.Load(), "helpers are given back")
		})
	}
}

// Whatever ends a shared read ends all of it: its error, the caller's
// cancellation or a panic reaches the caller, and nothing is left behind.
func TestSharedNodeSelectionEndsAsOne(t *testing.T) {
	engine, database, selection := sharedSelection(t)
	failure := errors.New("visitor")
	for name, end := range map[string]func(cancel context.CancelFunc) error{
		"visitor's error": func(context.CancelFunc) error { return failure },
		"cancellation":    func(cancel context.CancelFunc) error { cancel(); return nil },
		"visitor's panic": func(context.CancelFunc) error { panic(failure) },
	} {
		for _, after := range []int{1, 900, len(selection.IDs) - 1} {
			t.Run(fmt.Sprintf("%s after %d", name, after), func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				visits := 0
				read := func() (err error) {
					defer func() {
						if value := recover(); value != nil {
							err = value.(error)
						}
					}()
					return database.ReadNodeSelection(ctx, selection, func(int, *Node) error {
						if visits++; visits == after {
							return end(cancel)
						}
						return nil
					})
				}
				want := failure
				if name == "cancellation" {
					want = context.Canceled
				}
				require.ErrorIs(t, read(), want)
				require.Zero(t, nodeSelectionHelpers.busy.Load())
			})
		}
	}
	// Any worker can meet a record it cannot decode.
	for _, id := range []NodeID{"n0", "n5000", "n9998"} {
		t.Run("undecodable "+string(id), func(t *testing.T) {
			var body []byte
			key := nodeKey("docs:" + id)
			require.NoError(t, engine.withView(func(txn *badger.Txn) error {
				item, err := txn.Get(key)
				if err == nil {
					body, err = item.ValueCopy(nil)
				}
				return err
			}))
			write := func(value []byte) {
				require.NoError(t, engine.withUpdate(t.Context(), updateRequest{}, func(txn *badger.Txn) error { return txn.Set(key, value) }))
			}
			write([]byte("no node body"))
			err := database.ReadNodeSelection(t.Context(), selection, func(int, *Node) error { return nil })
			require.Error(t, err)
			require.NotErrorIs(t, err, context.Canceled, "the cause, not that the others stopped")
			write(body)
			require.Len(t, readSelection(t, database, selection), len(selection.IDs))
		})
	}
	require.NoError(t, engine.Close(), "no transaction is left open")
}

// Reads side by side share the helpers, and one that finds none reads alone.
func TestNodeSelectionHelpersAreBounded(t *testing.T) {
	_, database, selection := sharedSelection(t)
	var running sync.WaitGroup
	for range 8 {
		running.Go(func() {
			most, visits := int64(0), 0
			err := database.ReadNodeSelection(t.Context(), selection, func(int, *Node) error {
				most, visits = max(most, nodeSelectionHelpers.busy.Load()), visits+1
				return nil
			})
			if err != nil || visits != len(selection.IDs) || most > 4 {
				t.Errorf("%d of %d nodes, %d helpers at once: %v", visits, len(selection.IDs), most, err)
			}
		})
	}
	running.Wait()
	due := false
	pool := helperPool{due: func() bool { return due }}
	require.Zero(t, pool.take(nodeSelectionAlone, 0), "a small selection is read by its caller")
	require.Equal(t, 3, pool.take(3*nodeSelectionAlone, 0), "a helper for each further part")
	require.Equal(t, 1, pool.take(100*nodeSelectionAlone, 0), "what is left of half the processors")
	require.Zero(t, pool.take(100*nodeSelectionAlone, 0))
	for range 4 {
		pool.give()
	}
	require.Zero(t, pool.busy.Load())
	require.Zero(t, pool.take(100*nodeSelectionAlone, nodeSelectionWorkers-1), "a read has as many as it may")
	due = true
	require.Zero(t, pool.take(100*nodeSelectionAlone, 0), "a collection is due")
}

// Helpers end when a collection is due and give back what they have not read. The caller
// goes on alone, takes helpers again when it is over, and each node is read once.
func TestHelpersEndWhenACollectionIsDue(t *testing.T) {
	engine, database, selection := sharedSelection(t)
	// Short records first: how long the first ones are says nothing about the others.
	text := strings.Repeat("some words of a long text ", 250)
	var ids []NodeID
	for start := 0; start < 12000; start += 500 {
		var nodes []*Node
		for index := start; index < start+500; index++ {
			node := &Node{ID: NodeID(fmt.Sprintf("long%05d", index)), Properties: map[string]any{"short": int64(index)}}
			if index >= 256 {
				node.Properties["text"] = text
			}
			nodes, ids = append(nodes, node), append(ids, node.ID)
		}
		require.NoError(t, database.BulkCreateNodes(t.Context(), nodes))
	}
	selection.IDs = ids
	for name, sparse := range map[string]bool{"one pass": false, "one lookup each": true} {
		t.Run(name, func(t *testing.T) {
			selection := selection
			if sparse {
				selection.IDs = nil
				for index := 0; index < len(ids); index += 3 {
					selection.IDs = append(selection.IDs, ids[index])
				}
			}
			engine.nodeBodyCacheMu.Lock()
			clear(engine.nodeBodyCache)
			engine.nodeBodyCacheLRU.Init()
			engine.nodeBodyCacheMu.Unlock()
			// The visitor turns the collections on and off, and sees how many help meanwhile.
			var due atomic.Bool
			nodeSelectionHelpers.due = due.Load
			visits, count, during, again := make([]int, len(selection.IDs)), 0, int64(math.MaxInt64), false
			require.NoError(t, database.ReadNodeSelection(t.Context(), selection, func(position int, node *Node) error {
				visits[position]++
				count++
				switch phase := count * 5 / len(selection.IDs); phase {
				case 1, 3:
					due.Store(true)
					during = min(during, nodeSelectionHelpers.busy.Load())
				default:
					due.Store(false)
					again = again || phase == 2 && nodeSelectionHelpers.busy.Load() > 0
				}
				return nil
			}))
			for position, visited := range visits {
				require.Equal(t, 1, visited, "position %d", position)
			}
			require.Zero(t, during, "helpers while a collection is due")
			require.True(t, again, "helpers when it is over")
			require.Zero(t, nodeSelectionHelpers.busy.Load())
		})
	}
}

// A collection is due before one can begin, whatever GOGC and GOMEMLIMIT say, and no
// longer once its garbage is gone.
func TestCollectionDueBeforeOneBegins(t *testing.T) {
	const isolated = "NORNICDB_TEST_NODE_SELECTION_COLLECTION_CHILD"
	if os.Getenv(isolated) != "1" {
		// The fixed memory limit describes this test's heap. State retained by
		// earlier storage tests could already exceed it before the first allocation.
		command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCollectionDueBeforeOneBegins$", "-test.count=1", "-test.timeout=30s")
		command.Env = append(command.Environ(), isolated+"=1")
		output, err := command.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return
	}

	percent, limit := debug.SetGCPercent(100), debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetGCPercent(percent); debug.SetMemoryLimit(limit) })
	ballast := make([]byte, 64<<20)
	for name, set := range map[string]struct {
		percent int
		limit   int64
	}{"GOGC": {percent: 100, limit: math.MaxInt64}, "half of it": {percent: 50, limit: math.MaxInt64}, "GOMEMLIMIT": {percent: -1, limit: 256 << 20}} {
		t.Run(name, func(t *testing.T) {
			debug.SetGCPercent(set.percent)
			debug.SetMemoryLimit(set.limit)
			runtime.GC()
			runtime.GC() // and swept
			require.False(t, collectionDue(), "right after a collection")
			var garbage []byte
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			for collections := stats.NumGC; ; {
				if collectionDue() {
					break
				}
				garbage = make([]byte, 1<<20)
				runtime.ReadMemStats(&stats)
				require.Equal(t, collections, stats.NumGC, "a collection has begun unannounced")
			}
			runtime.KeepAlive(garbage)
		})
	}
	debug.SetGCPercent(-1)
	debug.SetMemoryLimit(math.MaxInt64)
	runtime.GC()
	require.False(t, collectionDue(), "none ever is")
	runtime.KeepAlive(ballast)
}

func BenchmarkCollectionDue(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		collectionDue()
	}
}

// The pass over the records stays with them when every one is selected, however long they
// are. Leaving a record it has delivered is no cost of the pass.
func TestPassReadsLongRecordsThatAreAllSelected(t *testing.T) {
	engine := createTestBadgerEngine(t)
	database := NewNamespacedEngine(engine, "docs")
	const stored = 2000
	text := strings.Repeat("some words of a long text ", 800)
	for start := 0; start < stored; start += 500 {
		var nodes []*Node
		for index := start; index < start+500; index++ {
			nodes = append(nodes, &Node{ID: NodeID(fmt.Sprintf("n%05d", index)), Properties: map[string]any{"short": int64(index), "text": text}})
		}
		require.NoError(t, database.BulkCreateNodes(t.Context(), nodes))
	}
	for every, onlyPass := range map[int]bool{1: true, 40: false} {
		var ids []NodeID
		for index := 0; index < stored; index += every {
			ids = append(ids, NodeID(fmt.Sprintf("docs:n%05d", index)))
		}
		require.NoError(t, engine.withView(func(txn *badger.Txn) error {
			visited := 0
			read := newNodeSelectionRead(engine, NodeSelection{IDs: ids, Properties: []string{"short"}}, func(int, *Node) error { visited++; return nil })
			records, scope := read.recordOrder()
			left, _, err := read.worker(txn, scope, read.answer).readRecords(t.Context(), records)
			require.NoError(t, err)
			require.Equal(t, onlyPass, len(left) == 0, "every %d. record: %d left", every, len(left))
			require.Equal(t, len(ids), visited+len(left))
			return nil
		}))
	}
}
