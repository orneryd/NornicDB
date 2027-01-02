package storage

import (
	"maps"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBadgerAdjacencyCacheFootprintAfterTargetedInvalidation(t *testing.T) {
	for _, byEdge := range []bool{false, true} {
		name := "by_node"
		if byEdge {
			name = "by_edge"
		}
		t.Run(name, func(t *testing.T) {
			engine := newTestMemoryEngine(t).BadgerEngine
			engine.adjCacheMaxNodes = 80_000
			engine.nodeCacheMaxBytes = 320 << 20
			nodes := make([]NodeID, 65_536)
			generation := engine.adjCacheGen.current()
			const source = ^uint64(0)
			for i := range nodes {
				nodes[i] = NodeID("cache:n" + strconv.Itoa(i))
				for _, outgoing := range []bool{true, false} {
					engine.adjCacheStore(generation, nodes[i], nil, source, outgoing)
				}
				engine.adjCacheStore(generation, nodes[i], []EdgeID{"cache:edge"}, source, true, "LINK")
			}
			require.Len(t, engine.outgoingAdjCache, len(nodes))
			require.Len(t, engine.incomingAdjCache, len(nodes))
			require.Len(t, engine.typedAdjCache, len(nodes))

			// Leave one posting in each cache so empty-only release cannot pass.
			invalidate := func(ids []NodeID) {
				if byEdge {
					for _, id := range ids {
						engine.adjCacheInvalidateForEdge(id, id)
					}
					return
				}
				engine.adjCacheInvalidate(ids...)
			}
			invalidate(nodes[1:])
			for _, outgoing := range []bool{true, false} {
				_, ok := engine.adjCacheLoad(nodes[0], outgoing)
				require.True(t, ok)
				_, ok = engine.adjCacheLoad(nodes[1], outgoing)
				require.False(t, ok)
			}
			key := typedAdjacencyKey{nodes[0], true, "LINK"}
			got, ok := engine.typedAdjCacheLoad(key, source)
			require.True(t, ok)
			require.Equal(t, []EdgeID{"cache:edge"}, got)
			_, ok = engine.typedAdjCacheLoad(key, source-1)
			require.False(t, ok)
			engine.adjCacheStore(generation, nodes[1], nil, source, true)
			require.Len(t, engine.outgoingAdjCache, 1, "a stale fill must be rejected")
			before := retainedHeapBytes()
			outgoing := make(map[NodeID][]EdgeID, len(engine.outgoingAdjCache))
			incoming := make(map[NodeID][]EdgeID, len(engine.incomingAdjCache))
			typed := make(map[typedAdjacencyDirection][]typedAdjacencyIDs, len(engine.typedAdjCache))
			maps.Copy(outgoing, engine.outgoingAdjCache)
			maps.Copy(incoming, engine.incomingAdjCache)
			maps.Copy(typed, engine.typedAdjCache)
			engine.outgoingAdjCache, engine.incomingAdjCache, engine.typedAdjCache = outgoing, incoming, typed
			freed := before - retainedHeapBytes()
			t.Logf("nearly empty adjacency maps retained %.3f MiB beyond live postings", float64(freed)/(1<<20))
			require.Less(t, freed, int64(1<<20))

			invalidate(nodes[:1])
			require.Zero(t, engine.typedAdjBytes)
			assertSmallEmptyGraphCaches(t, []*BadgerEngine{engine})
		})
	}
}

func TestBadgerBodyAndLookupCacheFootprintAfterTargetedInvalidation(t *testing.T) {
	engine := newTestMemoryEngine(t).BadgerEngine
	engine.nodeCacheMaxEntries = 80_000
	engine.edgeCacheMaxItems = 80_000
	engine.edgeTypeCacheMaxTypes = 80_000
	engine.labelFirstCacheMax = 80_000
	engine.nodeBodyCacheMaxBytes = 256 << 20
	ids := make([]NodeID, 65_536)
	const source = ^uint64(0)
	nodeGeneration := engine.nodeCacheGen.current()
	edgeGeneration := engine.edgeCacheGen.current()
	typeGeneration := engine.edgeTypeCacheGen.current()
	labelGeneration := engine.labelFirstCacheGen.current()
	for i := range ids {
		id := NodeID("cache:n" + strconv.Itoa(i))
		ids[i] = id
		node := &Node{ID: id, Labels: []string{string(id)}}
		edge := &Edge{ID: EdgeID(id), StartNode: id, EndNode: id, Type: string(id)}
		engine.cacheFillNode(nodeGeneration, node, nodeReadCacheQuery, source)
		engine.cacheFillNode(nodeGeneration, node, nodeReadCacheFull, source)
		engine.cacheStoreNodeBody(id, 1, node, source)
		engine.cacheFillEdge(edgeGeneration, edge, source)
		engine.edgeTypeCacheFill(typeGeneration, edge.Type, []*Edge{edge}, source)
		engine.labelCacheSetFirst(labelGeneration, string(id), id, source)
	}
	require.Len(t, engine.nodeCache, len(ids))
	require.Len(t, engine.queryNodeCache, len(ids))
	require.Len(t, engine.nodeBodyCache, len(ids))
	require.Len(t, engine.edgeCache, len(ids))
	require.Len(t, engine.edgeTypeCache, len(ids))
	require.Len(t, engine.labelFirstNodeCache, len(ids))

	invalidate := func(id NodeID) {
		engine.cacheDeleteNode(id, nodeCacheAllForms)
		engine.cacheDeleteEdge(EdgeID(id))
		engine.InvalidateEdgeTypeCache(string(id))
		engine.labelCacheInvalidateForNodeLabels([]string{string(id)}, id)
	}
	for _, id := range ids[1:] {
		invalidate(id)
	}
	id := ids[0]
	require.NotNil(t, engine.nodeCache[id])
	require.NotNil(t, engine.queryNodeCache[id])
	require.NotNil(t, engine.nodeBodyCache[id])
	require.NotNil(t, engine.edgeCache[EdgeID(id)])
	require.Len(t, engine.edgeTypeCache[string(id)], 1)
	require.Equal(t, id, engine.nodeCache[id].ID)
	require.Equal(t, id, engine.queryNodeCache[id].ID)
	require.Equal(t, id, engine.nodeBodyCache[id].node.ID)
	require.Equal(t, EdgeID(id), engine.edgeCache[EdgeID(id)].ID)
	require.Equal(t, source, engine.edgeCacheSources[EdgeID(id)].readTs)
	require.Equal(t, EdgeID(id), engine.edgeTypeCache[string(id)][0].ID)
	require.Equal(t, id, engine.labelFirstNodeCache[string(id)])
	require.Positive(t, engine.edgeTypeCacheCosts[string(id)])

	invalidate(id)
	require.Zero(t, engine.nodeCacheBytes)
	require.Zero(t, engine.nodeBodyCacheBytes)
	require.Zero(t, engine.nodeBodyCacheLRU.Len())
	require.Zero(t, engine.edgeCacheBytes)
	require.Zero(t, engine.edgeTypeCacheBytes)
	assertSmallEmptyGraphCaches(t, []*BadgerEngine{engine})
}
