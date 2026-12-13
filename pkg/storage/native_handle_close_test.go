package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nativeHandleEntries are the public engine entries that reach the Badger handle
// and hold no write admission of their own: each must be joined or refused.
func nativeHandleEntries(engine *BadgerEngine) map[string]func() error {
	return map[string]func() error{
		"Sync":  engine.Sync,
		"RunGC": engine.RunGC,
		"Size": func() error {
			engine.Size()
			return nil
		},
		"EstimateSize": func() error {
			engine.EstimateSize([]byte{prefixNode})
			return nil
		},
		"DataDirFreeSpace": func() error {
			_, err := engine.DataDirFreeSpace()
			return err
		},
		"ConsumeCleanShutdownMarker": func() error {
			_, err := engine.ConsumeCleanShutdownMarker(context.Background())
			return err
		},
		"MarkCleanShutdown": func() error { return engine.MarkCleanShutdown(context.Background()) },
		"PruneMVCCVersions": func() error {
			_, err := engine.PruneMVCCVersions(context.Background(), MVCCPruneOptions{})
			return err
		},
		"CheckIDDictionary": func() error {
			_, err := engine.CheckIDDictionary()
			return err
		},
		"clearBadgerPrefix": func() error { return engine.clearBadgerPrefix(context.Background(), prefixMVCCNodeHead) },
		"allocateMVCCVersion": func() error {
			_, err := engine.allocateMVCCVersion(context.Background(), nil, "test", time.Now())
			return err
		},
		"CreateEdge": func() error {
			return engine.CreateEdge(context.Background(), &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T"})
		},
	}
}

// Author: NOR-288 lane (Claude), 2026-10-31. After Close each entry answers
// "closed" or an empty result. None reaches the retired handle.
func TestNativeHandleEntriesAreRefusedAfterClose(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	valueless := map[string]bool{"Size": true, "EstimateSize": true}
	for name, entry := range nativeHandleEntries(engine) {
		t.Run(name, func(t *testing.T) {
			require.NotPanics(t, func() {
				err := entry()
				if !valueless[name] {
					assert.ErrorIs(t, err, ErrStorageClosed)
				}
			})
		})
	}
	lsm, vlog := engine.Size()
	assert.Zero(t, lsm+vlog)
	assert.Nil(t, engine.DB())
}

// Author: NOR-288 lane (Claude), 2026-10-31. Every entry runs repeatedly while
// the engine closes. A read of the handle Close releases is a data race under
// -race and a nil dereference without it.
func TestNativeHandleEntriesRaceClose(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	failures := make(chan string, 64)
	var running sync.WaitGroup
	for name, entry := range nativeHandleEntries(engine) {
		running.Add(1)
		go func() {
			defer running.Done()
			defer func() {
				if r := recover(); r != nil {
					failures <- fmt.Sprintf("%s used the retired handle: %v", name, r)
				}
			}()
			for !engine.work.Closing() {
				_ = entry()
			}
			_ = entry()
		}()
	}
	time.Sleep(20 * time.Millisecond)
	closed := make(chan error, 1)
	go func() { closed <- engine.Close() }()
	require.NoError(t, requireWithin(t, "Close with the entries running", closed))
	running.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
}

// A namespace hit reads the map under its own lock, without the engine lock
// or a Badger helper lease. Retiring the map must join this read as well.
func TestBadgerCloseJoinsNamespaceReaders(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	require.NoError(t, engine.EnsureNamespaceMVCC("test"))
	closed := make(chan error, 1)
	engine.mvccByNamespaceMu.RLock()
	go func() { closed <- engine.Close() }()
	// Wait for the retiring writer to queue, or for a premature close.
	assert.Eventually(t, func() bool {
		if !engine.mvccByNamespaceMu.TryRLock() {
			return true
		}
		engine.mvccByNamespaceMu.RUnlock()
		return len(closed) != 0
	}, 10*time.Second, time.Millisecond)
	premature := len(closed) != 0
	engine.mvccByNamespaceMu.RUnlock()
	require.NoError(t, requireWithin(t, "Close after releasing a namespace read", closed))
	require.False(t, premature, "Close retired the map during a namespace read")
	require.Nil(t, engine.mvccByNamespace)
	require.ErrorIs(t, engine.EnsureNamespaceMVCC("test"), ErrStorageClosed)
}
