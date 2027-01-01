package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAdjacentEdgeRequestDirectionsTypesAndSelfLoops(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("write-behind-%v", buffered), func(t *testing.T) {
			engine := newTestMemoryEngine(t).BadgerEngine
			if buffered {
				engine = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
			}
			for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
				_, err := engine.CreateNode(t.Context(), &Node{ID: id})
				require.NoError(t, err)
			}
			for _, edge := range []*Edge{
				{ID: "test:out", StartNode: "test:a", EndNode: "test:b", Type: "R"},
				{ID: "test:in", StartNode: "test:c", EndNode: "test:a", Type: "S"},
				{ID: "test:self", StartNode: "test:a", EndNode: "test:a", Type: "R"},
			} {
				edge.Properties = map[string]interface{}{"weight": int64(7)}
				if buffered {
					bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
						return tx.CreateEdge(t.Context(), edge)
					})
				} else {
					require.NoError(t, engine.CreateEdge(t.Context(), edge))
				}
			}
			for _, flushed := range []bool{false, true} {
				if flushed {
					if !buffered {
						continue
					}
					// This fixture has no drain worker. Drive replay synchronously.
					require.NoError(t, engine.FlushWriteBehind(context.Background()))
				}
				t.Run(fmt.Sprintf("flushed-%v", flushed), func(t *testing.T) {
					tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, tx.Rollback()) })
					for _, read := range []struct {
						name string
						call func(context.Context, AdjacentEdgeRead) ([]*Edge, error)
					}{
						{"engine", engine.ReadAdjacentEdges},
						{"stored-engine", engine.ReadStoredAdjacentEdges},
						{"stored-transaction", tx.ReadStoredAdjacentEdges},
						{"transaction", tx.ReadEdges},
					} {
						for _, headers := range []bool{false, true} {
							for _, tc := range []struct {
								direction AdjacentEdgeDirection
								types     []string
								want      []string
								other     NodeID
							}{
								{AdjacentOutgoing, []string{"R"}, []string{"test:out", "test:self"}, ""},
								{AdjacentIncoming, []string{"S"}, []string{"test:in"}, ""},
								{AdjacentIncoming, []string{"R"}, []string{"test:self"}, ""},
								{AdjacentIncoming, nil, []string{"test:in", "test:self"}, ""},
								{AdjacentIncoming, nil, []string{"test:self"}, "test:a"},
								{AdjacentBoth, []string{"R", "S"}, []string{"test:in", "test:out", "test:self"}, ""},
								{AdjacentBetween, []string{"R"}, []string{"test:out"}, "test:b"},
								{AdjacentOutgoing, []string{"missing"}, []string{}, ""},
								{AdjacentOutgoing, []string{"R"}, []string{"test:out"}, "test:b"},
								{AdjacentOutgoing, nil, []string{"test:out"}, "test:b"},
								{AdjacentIncoming, []string{"S"}, []string{"test:in"}, "test:c"},
								{AdjacentBoth, []string{"R"}, []string{"test:self"}, "test:a"},
								{AdjacentBoth, []string{"R", "S"}, []string{"test:out"}, "test:b"},
								{AdjacentOutgoing, []string{"R"}, []string{}, "test:c"},
							} {
								edges, err := read.call(t.Context(), AdjacentEdgeRead{Node: "test:a", Other: tc.other, Direction: tc.direction, Types: tc.types, Headers: headers})
								require.NoError(t, err, "%s headers=%v direction=%v", read.name, headers, tc.direction)
								require.Equal(t, tc.want, sortedEdgeIDStrings(edges), "self loops occur once and type alternatives are a union")
								if !headers {
									for _, edge := range edges {
										require.Equal(t, int64(7), edge.Properties["weight"])
									}
								}
							}
						}
					}
				})
			}
		})
	}
}

func TestTypedAdjacentHeadersKeepHistoricalTypeAndEndpoints(t *testing.T) {
	engine := newTestMemoryEngine(t).BadgerEngine
	for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
		_, err := engine.CreateNode(t.Context(), &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(t.Context(), &Edge{ID: "test:edge", StartNode: "test:a", EndNode: "test:b", Type: "old"}))
	reader, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Rollback()) })
	request := AdjacentEdgeRead{Node: "test:a", Types: []string{"old"}, Headers: true}
	for phase := 0; phase < 2; phase++ {
		edges, err := reader.ReadEdges(t.Context(), request)
		require.NoError(t, err)
		require.Len(t, edges, 1)
		require.Equal(t, EdgeID("test:edge"), edges[0].ID)
		require.Equal(t, NodeID("test:b"), edges[0].EndNode)
		require.Equal(t, "old", edges[0].Type)
		if phase == 0 {
			before, err := engine.GetEdge(t.Context(), "test:edge")
			require.NoError(t, err)
			after := CopyEdge(before)
			after.Type, after.EndNode = "new", "test:c"
			require.NoError(t, engine.UpdateEdge(t.Context(), EdgeUpdateRequest{Before: before, After: after}))
		}
	}
	fresh, err := engine.ReadAdjacentEdges(t.Context(), AdjacentEdgeRead{Node: "test:a", Types: []string{"new"}, Headers: true})
	require.NoError(t, err)
	require.Len(t, fresh, 1)
	require.Equal(t, NodeID("test:c"), fresh[0].EndNode)
}

// Versioned reads use their registered historical cut, not the current
// write-behind overlay captured by read-committed readers.
func TestVersionedAdjacentReadKeepsHistoricalCutAcrossBufferedUpdate(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := engine.CreateNode(t.Context(), &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(t.Context(), &Edge{ID: "test:edge", StartNode: "test:a", EndNode: "test:b", Type: "old"}))
	head, err := engine.GetEdgeCurrentHead(t.Context(), "test:edge")
	require.NoError(t, err)
	require.False(t, head.Version.IsZero())
	writer, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer func() { _ = writer.Rollback() }()
	require.NoError(t, writer.SetNamespace("test"))
	require.NoError(t, writer.SetImplicit(true))
	before, err := writer.GetEdge(t.Context(), "test:edge")
	require.NoError(t, err)
	after := CopyEdge(before)
	after.Type = "new"
	require.NoError(t, writer.UpdateEdge(t.Context(), EdgeUpdateRequest{Before: before, After: after}))
	require.NoError(t, writer.Commit())
	for _, headers := range []bool{false, true} {
		req := AdjacentEdgeRead{Node: "test:a", Types: []string{"old"}, Headers: headers}
		historical, err := engine.ReadAdjacentEdgesVisibleAt(t.Context(), req, head.Version)
		require.NoError(t, err)
		require.Equal(t, []string{"test:edge"}, sortedEdgeIDStrings(historical))
		require.Equal(t, "old", historical[0].Type)
		current, err := engine.ReadAdjacentEdges(t.Context(), req)
		require.NoError(t, err)
		require.Empty(t, current)
		req.Types = []string{"new"}
		current, err = engine.ReadAdjacentEdges(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, []string{"test:edge"}, sortedEdgeIDStrings(current))
	}
}

func TestTypedAdjacencyRetainsOnlyMatchingIDs(t *testing.T) {
	ctx := t.Context()
	b := newTestMemoryEngine(t).BadgerEngine
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := b.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	for i := 0; i < 32; i++ {
		require.NoError(t, b.CreateEdge(ctx, &Edge{ID: EdgeID(fmt.Sprintf("test:e%d", i)), StartNode: "test:a", EndNode: "test:b", Type: "LINK"}))
	}
	req := AdjacentEdgeRead{Node: "test:b", Direction: AdjacentIncoming, Types: []string{"CORRECTS"}, Headers: true}
	read := func(want int) {
		t.Helper()
		edges, err := b.ReadAdjacentEdges(ctx, req)
		require.NoError(t, err)
		require.Len(t, edges, want)
		ids, hit := b.adjCacheLoad(req.Node, false, req.Types...)
		require.True(t, hit)
		require.Len(t, ids, want)
		if want == 1 {
			require.Equal(t, EdgeID("test:correct"), ids[0])
			require.Equal(t, ids[0], edges[0].ID)
			if req.Headers {
				require.Nil(t, edges[0].Properties)
			} else {
				require.Equal(t, "value", edges[0].Properties["prop"])
			}
		}
	}
	read(0)
	read(0)
	create := func() {
		t.Helper()
		require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:correct", StartNode: "test:a", EndNode: "test:b", Type: "CORRECTS", Properties: map[string]any{"prop": "value"}}))
	}
	create()
	read(1)
	require.NoError(t, b.DeleteEdge(ctx, "test:correct"))
	read(0)
	create()
	read(1)
	read(1)
	req.Headers = false
	read(1)
	b.adjCacheInvalidate()
	read(1)
	req.Headers = true
	read(1)
	before, err := b.GetEdge(ctx, "test:correct")
	require.NoError(t, err)
	after := CopyEdge(before)
	after.Type = "LINK"
	require.NoError(t, b.UpdateEdge(ctx, EdgeUpdateRequest{Before: before, After: after}))
	read(0)
	req.Types = nil
	all, err := b.ReadAdjacentEdges(ctx, req)
	require.NoError(t, err)
	require.Len(t, all, 33)
}

func TestTypedAdjacencyGenerationAndBudget(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	b.nodeCacheMaxBytes = 8192
	gen := b.adjCacheGen.current()
	// Startup can publish a large-commit block. As for a real reader, the
	// posting's source must be the store's published cut, not a fixed number.
	source := b.db.oracle.published.Load()
	require.Positive(t, source)
	key := typedAdjacencyKey{"test:a", true, "VISIBLE"}
	ids := []EdgeID{"test:original"}
	b.adjCacheStore(gen, key.node, ids, source, key.outgoing, key.kind)
	ids[0] = "test:mutated"
	_, ok := b.typedAdjCacheLoad(key, source-1)
	require.False(t, ok, "an older cut must not see a later posting")
	got, ok := b.typedAdjCacheLoad(key, source)
	require.True(t, ok)
	require.Equal(t, []EdgeID{"test:original"}, got)
	b.adjCacheInvalidate(key.node)
	b.adjCacheStore(gen, key.node, nil, source, key.outgoing, key.kind)
	_, ok = b.typedAdjCacheLoad(key, source)
	require.False(t, ok, "a pre-mutation reader may not republish its posting")
	gen = b.adjCacheGen.current()
	for i := 0; i < 50; i++ {
		b.adjCacheStore(gen, key.node, ids, source, true, fmt.Sprintf("kind%d", i))
	}
	require.Positive(t, b.typedAdjBytes)
	require.LessOrEqual(t, b.typedAdjBytes, b.nodeReadCacheLimit()/16)
	require.Less(t, len(b.typedAdjCache), 50)
	b.adjCacheStore(gen, key.node, make([]EdgeID, 100), source, true, "large")
	_, ok = b.adjCacheLoad(key.node, true, "large")
	require.False(t, ok)
	b.adjCacheInvalidate()
	require.Empty(t, b.typedAdjCache)
	require.Zero(t, b.typedAdjBytes)
}

func TestTypedAdjacencyBoundEndpointDoesNotTruncatePosting(t *testing.T) {
	ctx := t.Context()
	engine := newTestMemoryEngine(t).BadgerEngine
	for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
		_, err := engine.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	for _, id := range []NodeID{"test:b", "test:c"} {
		require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: EdgeID(id) + "-edge", StartNode: "test:a", EndNode: id, Type: "LINK"}))
	}
	reader, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Rollback()) })
	req := AdjacentEdgeRead{Node: "test:a", Direction: AdjacentOutgoing, Other: "test:b", Types: []string{"LINK"}, Headers: true}
	one, err := reader.ReadEdges(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []string{"test:b-edge"}, sortedEdgeIDStrings(one))
	req.Other = ""
	all, err := engine.ReadAdjacentEdges(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []string{"test:b-edge", "test:c-edge"}, sortedEdgeIDStrings(all))
}

func TestTypedAdjacencyInvalidatesOnlyAffectedNodes(t *testing.T) {
	ctx := t.Context()
	b := newTestMemoryEngine(t).BadgerEngine
	for _, id := range []NodeID{"test:a", "test:b", "test:c", "test:d"} {
		_, err := b.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	req := AdjacentEdgeRead{Node: "test:a", Types: []string{"LINK"}, Headers: true}
	edges, err := b.ReadAdjacentEdges(ctx, req)
	require.NoError(t, err)
	require.Empty(t, edges)
	charge := b.typedAdjBytes
	require.Positive(t, charge)
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:peer", StartNode: "test:c", EndNode: "test:d", Type: "LINK"}))
	_, hit := b.adjCacheLoad(req.Node, true, req.Types...)
	require.True(t, hit, "unrelated mutation must keep a warm typed posting")
	require.Equal(t, charge, b.typedAdjBytes)
	beforeLocal := b.db.oracle.published.Load()
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:local", StartNode: "test:a", EndNode: "test:b", Type: "LINK"}))
	_, hit = b.adjCacheLoad(req.Node, true, req.Types...)
	require.False(t, hit)
	require.Zero(t, b.typedAdjBytes)

	// A pinned reader can capture the new generation while still reading
	// the old, empty posting. Its source alone must prevent a stale fill.
	b.adjCacheStore(b.adjCacheGen.current(), req.Node, nil, beforeLocal, true, req.Types...)
	_, hit = b.adjCacheLoad(req.Node, true, req.Types...)
	require.False(t, hit)
	edges, err = b.ReadAdjacentEdges(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []string{"test:local"}, sortedEdgeIDStrings(edges))
	ids, hit := b.adjCacheLoad(req.Node, true, req.Types...)
	require.True(t, hit)
	require.Equal(t, []EdgeID{"test:local"}, ids)
}

func TestTypedAdjacencyReusesCompleteSmallPosting(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	ids := []EdgeID{"test:first", "test:second"}
	b.adjCacheStore(b.adjCacheGen.current(), "test:a", ids, b.db.oracle.published.Load(), true)
	got, hit := b.adjCacheLoad("test:a", true, "LINK")
	require.True(t, hit)
	require.Equal(t, ids, got)
}

func TestTypedAdjacencyPostingLimitsAndDirectionalEviction(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	b.adjCacheMaxNodes = 2
	source := b.db.oracle.published.Load()
	gen := b.adjCacheGen.current()
	for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
		for i := 0; i < 2*maxTypedAdjacencyPostingsPerNode+1; i++ {
			b.adjCacheStore(gen, id, []EdgeID{"test:edge"}, source, i%2 == 0, fmt.Sprintf("kind%d", i))
			require.LessOrEqual(t, len(b.typedAdjCache[typedAdjacencyDirection{id, true}])+len(b.typedAdjCache[typedAdjacencyDirection{id, false}]), maxTypedAdjacencyPostingsPerNode)
			require.LessOrEqual(t, len(b.typedAdjCache), b.adjCacheMaxNodes)
		}
	}
	b.adjCacheInvalidateForEdge("test:c", "test:a")
	require.NotContains(t, b.typedAdjCache, typedAdjacencyDirection{"test:c", true})
	require.NotContains(t, b.typedAdjCache, typedAdjacencyDirection{"test:a", false})
	b.adjCacheInvalidate("test:a", "test:b", "test:c")
	require.Zero(t, b.typedAdjBytes)
	large := make([]EdgeID, snapshotAdjacencyCacheMaxEdgeIDs+1)
	b.adjCacheStore(b.adjCacheGen.current(), "test:a", large, source, true)
	_, hit := b.adjCacheLoad("test:a", true, "LINK")
	require.False(t, hit, "a large complete posting would hydrate unrelated relationship bodies")
	got, hit := b.adjCacheLoad("test:a", true)
	require.True(t, hit)
	require.Equal(t, large, got)
}

func TestTypedAdjacencySaturatedTypeCycle(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	const node NodeID = "test:hub"
	source := b.db.oracle.published.Load()
	for pass := 0; pass < 3; pass++ {
		hits := 0
		for i := 0; i < maxTypedAdjacencyPostingsPerNode+1; i++ {
			kind := fmt.Sprintf("K%d", i)
			if _, hit := b.adjCacheLoad(node, true, kind); hit {
				hits++
			} else {
				b.adjCacheStore(b.adjCacheGen.current(), node, nil, source, true, kind)
			}
		}
		if pass > 0 {
			require.Equal(t, maxTypedAdjacencyPostingsPerNode, hits)
		}
	}
}

func TestTypedAdjacencyRetiresOnlyWrittenDirections(t *testing.T) {
	ctx := t.Context()
	b := newTestMemoryEngine(t).BadgerEngine
	nodes := []NodeID{"test:a", "test:b", "test:c", "test:d"}
	for _, id := range nodes {
		_, err := b.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	read := func(node NodeID, out bool, want int) {
		t.Helper()
		direction := AdjacentIncoming
		if out {
			direction = AdjacentOutgoing
		}
		edges, err := b.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: node, Direction: direction, Types: []string{"LINK"}, Headers: true})
		require.NoError(t, err)
		require.Len(t, edges, want)
	}
	check := func(node NodeID, out, hit bool) {
		t.Helper()
		_, got := b.adjCacheLoad(node, out, "LINK")
		require.Equal(t, hit, got, "node=%s outgoing=%v", node, out)
	}
	for _, id := range nodes {
		read(id, true, 0)
		read(id, false, 0)
	}
	before := &Edge{ID: "test:edge", StartNode: nodes[0], EndNode: nodes[1], Type: "LINK"}
	require.NoError(t, b.CreateEdge(ctx, before))
	check(nodes[0], false, true)
	check(nodes[1], true, true)
	check(nodes[0], true, false)
	check(nodes[1], false, false)
	read(nodes[0], true, 1)
	read(nodes[1], false, 1)
	before, err := b.GetEdge(ctx, before.ID)
	require.NoError(t, err)
	after := CopyEdge(before)
	after.StartNode, after.EndNode = nodes[2], nodes[3]
	require.NoError(t, b.UpdateEdge(ctx, EdgeUpdateRequest{Before: before, After: after}))
	for i, id := range nodes {
		check(id, i%2 == 0, false)
		check(id, i%2 != 0, true)
		want := 0
		if i >= 2 {
			want = 1
		}
		read(id, i%2 == 0, want)
	}
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:loop", StartNode: nodes[0], EndNode: nodes[0], Type: "LINK"}))
	for _, out := range []bool{true, false} {
		check(nodes[0], out, false)
		read(nodes[0], out, 1)
	}
	require.NoError(t, b.DeleteEdge(ctx, "test:loop"))
	for _, out := range []bool{true, false} {
		check(nodes[0], out, false)
		read(nodes[0], out, 0)
	}
}
