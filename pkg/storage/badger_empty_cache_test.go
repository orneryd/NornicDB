package storage

import (
	"fmt"
	"path/filepath"
	"runtime"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestBadgerEmptyGraphCacheFootprint(t *testing.T) {
	for _, entries := range []int{10_000, 100_000, 200_000, 400_000} {
		for _, stores := range []int{1, 4} {
			t.Run(fmt.Sprintf("entries_%d/stores_%d", entries, stores), func(t *testing.T) {
				engines := make([]*BadgerEngine, stores)
				for at := range engines {
					opts := BadgerOptions{DataDir: t.TempDir(), HighPerformance: true, NodeCacheMaxEntries: entries}
					created, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
					require.NoError(t, err)
					require.NoError(t, created.Close())
					engines[at], err = fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
					require.NoError(t, err)
				}
				assertSmallEmptyGraphCaches(t, engines)
			})
		}
	}
}

func TestBadgerEmptyGraphCacheFootprintAfterRestore(t *testing.T) {
	opts := BadgerOptions{DataDir: t.TempDir(), HighPerformance: true, NodeCacheMaxEntries: 200_000}
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "empty.backup")
	require.NoError(t, source.Backup(path))
	require.NoError(t, source.Close())

	opts.DataDir = t.TempDir()
	target, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
	require.NoError(t, err)
	id := NodeID("cache:old")
	_, err = target.CreateNode(t.Context(), &Node{ID: id})
	require.NoError(t, err)
	require.NoError(t, target.CreateEdge(t.Context(), &Edge{ID: "cache:old-edge", StartNode: id, EndNode: id, Type: "LINK"}))
	_, err = target.ReadAdjacentEdges(t.Context(), AdjacentEdgeRead{Node: id})
	require.NoError(t, err)
	target.adjCacheInvalidate()
	require.NoError(t, target.Restore(path))
	assertSmallEmptyGraphCaches(t, []*BadgerEngine{target})

	// After replacement, normal writes and reads must still populate caches.
	id = "cache:new"
	_, err = target.CreateNode(t.Context(), &Node{ID: id})
	require.NoError(t, err)
	require.NoError(t, target.CreateEdge(t.Context(), &Edge{ID: "cache:new-edge", StartNode: id, EndNode: id, Type: "LINK"}))
	edges, err := target.ReadAdjacentEdges(t.Context(), AdjacentEdgeRead{Node: id})
	require.NoError(t, err)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("cache:new-edge"), edges[0].ID)
}

// Test the retained footprint of the five cache tables separately from the
// Badger memtable, SST cache and other allocations made by an engine open.
func assertSmallEmptyGraphCaches(t *testing.T, engines []*BadgerEngine) {
	t.Helper()
	retained := func() int64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	before := retained()
	for _, engine := range engines {
		engine.nodeCacheMu.Lock()
		require.Empty(t, engine.nodeCache)
		engine.nodeCache = make(map[NodeID]*Node)
		engine.nodeCacheMu.Unlock()
		engine.nodeBodyCacheMu.Lock()
		require.Empty(t, engine.nodeBodyCache)
		engine.nodeBodyCache = make(map[NodeID]*nodeBodyCacheEntry)
		engine.nodeBodyCacheMu.Unlock()
		engine.edgeCacheMu.Lock()
		require.Empty(t, engine.edgeCache)
		engine.edgeCache = make(map[EdgeID]*Edge)
		engine.edgeCacheMu.Unlock()
		engine.adjCacheMu.Lock()
		require.Empty(t, engine.outgoingAdjCache)
		require.Empty(t, engine.incomingAdjCache)
		engine.outgoingAdjCache = make(map[NodeID][]EdgeID)
		engine.incomingAdjCache = make(map[NodeID][]EdgeID)
		engine.adjCacheMu.Unlock()
	}
	freed := before - retained()
	runtime.KeepAlive(engines)
	t.Logf("five empty maps retained %.3f MiB per store", float64(freed)/float64(len(engines))/(1<<20))
	require.Less(t, freed, int64(len(engines))<<20)
}
