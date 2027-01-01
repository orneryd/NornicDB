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

// Measure cache backing tables independently of the Badger memtables, SST
// cache and other allocations made by opening the engine.
func assertSmallEmptyGraphCaches(t *testing.T, engines []*BadgerEngine) {
	t.Helper()
	before := retainedHeapBytes()
	for _, engine := range engines {
		engine.nodeCacheMu.Lock()
		require.Empty(t, engine.nodeCache)
		require.Empty(t, engine.queryNodeCache)
		engine.nodeCache, engine.queryNodeCache = nil, nil
		engine.nodeCacheMu.Unlock()
		engine.nodeBodyCacheMu.Lock()
		require.Empty(t, engine.nodeBodyCache)
		engine.nodeBodyCache = nil
		engine.nodeBodyCacheMu.Unlock()
		engine.edgeCacheMu.Lock()
		require.Empty(t, engine.edgeCache)
		require.Empty(t, engine.edgeCacheSources)
		engine.edgeCache, engine.edgeCacheSources = nil, nil
		engine.edgeCacheMu.Unlock()
		engine.adjCacheMu.Lock()
		require.Empty(t, engine.outgoingAdjCache)
		require.Empty(t, engine.incomingAdjCache)
		require.Empty(t, engine.typedAdjCache)
		engine.outgoingAdjCache, engine.incomingAdjCache, engine.typedAdjCache = nil, nil, nil
		engine.adjCacheMu.Unlock()
		engine.edgeTypeCacheMu.Lock()
		require.Empty(t, engine.edgeTypeCache)
		require.Empty(t, engine.edgeTypeCacheCosts)
		engine.edgeTypeCache, engine.edgeTypeCacheCosts = nil, nil
		engine.edgeTypeCacheMu.Unlock()
		engine.labelFirstNodeCacheMu.Lock()
		require.Empty(t, engine.labelFirstNodeCache)
		engine.labelFirstNodeCache = nil
		engine.labelFirstNodeCacheMu.Unlock()
	}
	freed := before - retainedHeapBytes()
	runtime.KeepAlive(engines)
	t.Logf("empty graph cache tables retained %.3f MiB per store", float64(freed)/float64(len(engines))/(1<<20))
	require.Less(t, freed, int64(len(engines))<<20)
}
