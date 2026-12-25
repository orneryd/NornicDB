package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBadgerRelationshipCacheBudgets(t *testing.T) {
	b := createTestBadgerEngine(t)
	b.nodeCacheMaxBytes = 4096
	ctx := t.Context()
	for _, id := range []NodeID{"test:from", "test:to"} {
		_, err := b.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	for i := range 8 {
		edge := &Edge{ID: EdgeID(fmt.Sprintf("test:r%d", i)), StartNode: "test:from", EndNode: "test:to", Type: "LINK", Properties: map[string]any{"data": make([]byte, 1500), "i": int64(i)}}
		require.NoError(t, tx.CreateEdge(ctx, edge))
	}
	require.NoError(t, tx.Commit())
	check := func() {
		t.Helper()
		b.edgeCacheMu.RLock()
		defer b.edgeCacheMu.RUnlock()
		var size int64
		for _, edge := range b.edgeCache {
			size += estimateRetainedEdgeBytes(edge)
		}
		require.NotEmpty(t, b.edgeCache)
		require.Equal(t, size, b.edgeCacheBytes)
		require.Len(t, b.edgeCacheSources, len(b.edgeCache))
		require.LessOrEqual(t, size, b.nodeCacheMaxBytes)
	}
	check()
	for range 2 {
		edges, err := b.GetEdgesByType(ctx, "LINK")
		require.NoError(t, err)
		require.Len(t, edges, 8)
		b.edgeTypeCacheMu.RLock()
		_, ok := b.edgeTypeCache["LINK"]
		b.edgeTypeCacheMu.RUnlock()
		require.False(t, ok, "retained oversized whole-type result")
		rows, err := b.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Direction: AdjacentBetween, Node: "test:from", Other: "test:to"})
		require.NoError(t, err)
		require.Len(t, rows, 8)
		for _, e := range rows {
			require.Len(t, e.Properties["data"], 1500)
			require.Equal(t, EdgeID(fmt.Sprintf("test:r%d", e.Properties["i"])), e.ID)
		}
		check()
	}
}

func TestBadgerTypedPropertyCacheCost(t *testing.T) {
	require.Zero(t, EstimateNodeReadCacheBytes(nil))
	for _, value := range []any{make([]float32, 2048), make([]float64, 1024), make([]int64, 1024), make([]bool, 8192)} {
		n := &Node{ID: "test:n", Properties: map[string]any{"outer": map[string]any{"value": value}}}
		require.GreaterOrEqual(t, EstimateNodeReadCacheBytes(n), int64(8192))
		require.GreaterOrEqual(t, estimateNodeBodyCacheBytes(n), int64(8192))
		b := &BadgerEngine{nodeCacheMaxBytes: 4096}
		b.putNodeLocked(n, nodeReadCacheFull)
		require.Empty(t, b.nodeCache)
		b.putEdgeLocked(&Edge{ID: "test:e", Properties: n.Properties}, 1, 1)
		require.Empty(t, b.edgeCache)
		require.Zero(t, b.edgeCacheBytes)
	}
}

func TestBadgerRelationshipCacheRetirement(t *testing.T) {
	b := createTestBadgerEngine(t)
	b.nodeCacheMaxBytes = 1024
	b.edgeCacheMaxItems = 1
	b.edgeTypeCacheMaxTypes = 2
	a := &Edge{ID: "one:a", Type: "A", Properties: map[string]any{"data": make([]byte, 300)}}
	c := &Edge{ID: "two:c", Type: "C", Properties: map[string]any{"data": make([]byte, 300)}}
	source := b.db.oracle.published.Load()
	gen := b.edgeCacheGen.current()
	b.cacheFillEdgeAtVersion(gen, a, source-1, source)
	_, ok := b.cacheLoadEdgeAtVersion(a.ID, source-1)
	require.True(t, ok)
	_, ok = b.cacheLoadEdgeAtVersion(a.ID, source)
	require.False(t, ok)
	b.cacheFillEdgeAtVersion(gen, c, source, source)
	require.NotContains(t, b.edgeCacheSources, a.ID)
	require.Equal(t, estimateRetainedEdgeBytes(c), b.edgeCacheBytes)
	b.cacheStoreEdge(&Edge{ID: c.ID, Type: "C", Properties: map[string]any{"oversize": make([]byte, 1024)}}, source)
	b.cacheFillEdgeAtVersion(gen, c, source, source)
	require.Empty(t, b.edgeCache)
	require.Empty(t, b.edgeCacheSources)
	require.Zero(t, b.edgeCacheBytes)

	fill := func(e *Edge) { b.edgeTypeCacheFill(b.edgeTypeCacheGen.current(), e.Type, []*Edge{e}, source) }
	fill(a)
	charge := b.edgeTypeCacheBytes
	require.Positive(t, charge)
	fill(a)
	require.Equal(t, charge, b.edgeTypeCacheBytes)
	fill(c)
	require.NotContains(t, b.edgeTypeCache, "A")
	require.Equal(t, charge, b.edgeTypeCacheBytes)
	b.invalidateEdgeTypeCacheByPrefix("two:")
	require.Zero(t, b.edgeTypeCacheBytes)
	require.Empty(t, b.edgeTypeCacheCosts)
	fill(a)
	b.InvalidateEdgeTypeCache("A", "A")
	require.Zero(t, b.edgeTypeCacheBytes)
	b.cacheStoreEdge(a, source)
	fill(c)
	b.invalidateCachesAfterRestore()
	require.Empty(t, b.edgeCacheSources)
	require.Empty(t, b.edgeTypeCacheCosts)
	require.Zero(t, b.edgeCacheBytes)
	require.Zero(t, b.edgeTypeCacheBytes)
}
