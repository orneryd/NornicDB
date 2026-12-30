package storage

import (
	"context"
	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"

	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// txReadFixture builds a small graph that exercises every committed
// read path on *BadgerTransaction:
//
//	test:alice -KNOWS->   test:bob
//	test:alice -KNOWS->   test:carol     (second alice→other KNOWS edge)
//	test:bob   -FOLLOWS-> test:carol
//	test:dave  -REVIEWS-> test:doc       (separate "other" namespace)
//
// Labels: alice/bob/carol/dave are People; alice is also Engineer; doc
// is Document. The mix of types, multi-edges, and shared endpoints is
// deliberate so the assertions below distinguish "the right edge" from
// "any edge with these endpoints."
//
// Each namespace is committed in its own transaction because the storage
// layer pins every transaction to a single namespace; the cross-namespace
// REVIEWS edge that previously linked the two roots is omitted so the
// fixture remains within the supported invariants.
//
// Returns the engine; tests open a fresh transaction to layer pending
// writes onto the committed state.
func txReadFixture(t *testing.T) *MemoryEngine {
	t.Helper()
	engine := newTestMemoryEngine(t)

	commitNamespace := func(nodes []*Node, edges []*Edge) {
		tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		for _, n := range nodes {
			_, err := tx.CreateNode(t.Context(), n)
			require.NoError(t, err, "CreateNode(%q)", n.ID)
		}
		for _, e := range edges {
			require.NoError(t, tx.CreateEdge(t.Context(), e), "CreateEdge(%q)", e.ID)
		}
		require.NoError(t, tx.Commit())
	}

	commitNamespace(
		[]*Node{
			{ID: "test:alice", Labels: []string{"Person", "Engineer"}, Properties: map[string]any{"name": "Alice"}},
			{ID: "test:bob", Labels: []string{"Person"}, Properties: map[string]any{"name": "Bob"}},
			{ID: "test:carol", Labels: []string{"Person"}, Properties: map[string]any{"name": "Carol"}},
			{ID: "test:dave", Labels: []string{"Person"}, Properties: map[string]any{"name": "Dave"}},
		},
		[]*Edge{
			{ID: "test:e-knows-1", StartNode: "test:alice", EndNode: "test:bob", Type: "KNOWS", Properties: map[string]any{"since": int64(2020)}},
			{ID: "test:e-knows-2", StartNode: "test:alice", EndNode: "test:carol", Type: "KNOWS", Properties: map[string]any{"since": int64(2021)}},
			{ID: "test:e-follows", StartNode: "test:bob", EndNode: "test:carol", Type: "FOLLOWS", Properties: map[string]any{"strength": "weak"}},
		},
	)
	commitNamespace(
		[]*Node{
			{ID: "other:doc", Labels: []string{"Document"}, Properties: map[string]any{"title": "Spec"}},
		},
		nil,
	)
	return engine
}

// edgeIDs is a deterministic helper for asserting on collected edge IDs
// regardless of iteration order.
func edgeIDs(edges []*Edge) []string {
	out := make([]string, 0, len(edges))
	for _, e := range edges {
		out = append(out, string(e.ID))
	}
	sort.Strings(out)
	return out
}

// nodeIDs is the node-side analogue.
func nodeIDs(nodes []*Node) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, string(n.ID))
	}
	sort.Strings(out)
	return out
}

func TestTxReads_StreamNodesByLabelProjected_MergesSnapshotAndPendingWrites(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	bob, err := tx.GetNode(t.Context(), "test:bob")
	require.NoError(t, err)
	bob.Properties["name"] = "Robert"
	bob.Properties["secret"] = "not projected"
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: bob, Policy: ClientNodeEdits}))
	require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:carol", CascadeEdges))
	_, err = tx.CreateNode(t.Context(), &Node{
		ID: "test:erin", Labels: []string{"Person"},
		Properties: map[string]any{"name": "Erin", "secret": "not projected"},
	})
	require.NoError(t, err)

	var nodes []*Node
	err = tx.StreamNodesByLabelProjected(context.Background(), "Person", []string{"name"}, func(node *Node) error {
		nodes = append(nodes, node)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"test:alice", "test:bob", "test:dave", "test:erin"}, nodeIDs(nodes))
	for _, node := range nodes {
		require.NotContains(t, node.Properties, "secret")
	}
	for _, node := range nodes {
		if node.ID == "test:bob" {
			require.Equal(t, "Robert", node.Properties["name"])
		}
	}
}

func TestTxReads_StreamNodesByLabelProjected_CallbackCanReadWithPendingWrites(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:pending", Labels: []string{"Person"}})
	require.NoError(t, err)

	for _, pass := range []string{"initial", "cached"} {
		t.Run(pass, func(t *testing.T) {
			var visited []NodeID
			lockAvailable := true
			err := tx.StreamNodesByLabelProjected(context.Background(), "Person", []string{"name"}, func(node *Node) error {
				visited = append(visited, node.ID)
				if !tx.mu.TryLock() {
					lockAvailable = false
					return ErrIterationStopped
				}
				tx.mu.Unlock()
				readBack, err := tx.GetNode(t.Context(), node.ID)
				if err != nil {
					return err
				}
				if readBack.ID != node.ID {
					return ErrNotFound
				}
				return nil
			})
			require.True(t, lockAvailable, "a projected stream callback must be able to read through the transaction")
			require.NoError(t, err)
			require.Equal(t, []NodeID{"test:alice", "test:bob", "test:carol", "test:dave", "test:pending"}, visited)
		})
	}
}

func BenchmarkTxReads_StreamNodesByLabelProjectedWithPendingWrites(b *testing.B) {
	engine, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(b, err)
	b.Cleanup(func() { _ = engine.Close() })
	for _, name := range []string{"alice", "bob", "carol"} {
		_, err := engine.CreateNode(b.Context(), &Node{ID: NodeID("bench:" + name), Labels: []string{"Person"}, Properties: map[string]any{"name": name}})
		require.NoError(b, err)
	}
	tx, err := engine.BeginTransaction(b.Context(), OrdinaryBegin)
	require.NoError(b, err)
	b.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.CreateNode(b.Context(), &Node{ID: "bench:pending", Labels: []string{"Person"}})
	require.NoError(b, err)
	properties := []string{"name"}
	visited := 0
	visit := func(*Node) error {
		visited++
		return nil
	}
	require.NoError(b, tx.StreamNodesByLabelProjected(context.Background(), "Person", properties, visit))
	require.Equal(b, 4, visited)
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		visited = 0
		if err := tx.StreamNodesByLabelProjected(context.Background(), "Person", properties, visit); err != nil || visited != 4 {
			b.Fatalf("stream visited %d nodes: %v", visited, err)
		}
	}
}

func TestTxReads_StreamNodesByLabelProjected_StopsWithoutMaterializingRemainder(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	visited := 0
	err = tx.StreamNodesByLabelProjected(context.Background(), "Person", []string{"name"}, func(*Node) error {
		visited++
		return ErrIterationStopped
	})
	require.ErrorIs(t, err, ErrIterationStopped)
	require.Equal(t, 1, visited)
	require.Empty(t, tx.snapshotProjectedLabelNodes, "an incomplete stream must not be cached")
}

func TestTxReads_StreamNodesByLabelProjected_ReplaysBoundedPrefixAndResumes(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	t.Cleanup(func() { _ = tx.Rollback() })

	visited := 0
	err = tx.StreamNodesByLabelProjected(context.Background(), "Person", []string{"name"}, func(*Node) error {
		visited++
		return ErrIterationStopped
	})
	require.ErrorIs(t, err, ErrIterationStopped)
	require.Equal(t, 1, visited)
	require.Len(t, tx.snapshotLabelPrefixNodes, 1, "an early stop should retain only its bounded prefix")
	require.Empty(t, tx.snapshotProjectedLabelNodes, "an incomplete prefix must not be treated as a complete stream")

	alice, err := tx.GetNode(t.Context(), "test:alice")
	require.NoError(t, err)
	alice.Properties["name"] = "Alicia"
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: alice, Policy: ClientNodeEdits}))
	require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:bob", CascadeEdges))
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:erin", Labels: []string{"Person"}, Properties: map[string]any{"name": "Erin"}})
	require.NoError(t, err)

	var nodes []*Node
	err = tx.StreamNodesByLabelProjected(context.Background(), "Person", []string{"name"}, func(node *Node) error {
		nodes = append(nodes, node)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"test:alice", "test:carol", "test:dave", "test:erin"}, nodeIDs(nodes))
	require.Equal(t, "Alicia", nodes[0].Properties["name"], "the cached prefix must apply pending updates")
	require.Len(t, tx.snapshotProjectedLabelNodes, 1, "resuming to completion should promote the result to a complete snapshot cache")
	require.Empty(t, tx.snapshotLabelPrefixNodes, "completed replay should release the partial prefix")
}

func TestTxReads_StreamNodesByLabel_UnprojectedPrefixAndLargePayloadGuard(t *testing.T) {
	engine := txReadFixture(t)
	alice, err := engine.GetNode(t.Context(), "test:alice")
	require.NoError(t, err)
	alice.Properties["large"] = strings.Repeat("x", maxSnapshotLabelPrefixNodeBytes+1)
	require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: alice}))

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	t.Cleanup(func() { _ = tx.Rollback() })

	err = tx.StreamNodesByLabelProjected(context.Background(), "Person", nil, func(*Node) error {
		return ErrIterationStopped
	})
	require.ErrorIs(t, err, ErrIterationStopped)
	require.Empty(t, tx.snapshotLabelPrefixNodes, "large full-node results must not be retained as a partial prefix")

	largeID := NodeID("test:large")
	_, err = tx.CreateNode(t.Context(), &Node{ID: largeID, Labels: []string{"Person"}, Properties: map[string]any{"name": "Large"}})
	require.NoError(t, err)
	seen := make([]NodeID, 0, 5)
	err = tx.StreamNodesByLabelProjected(context.Background(), "Person", nil, func(node *Node) error {
		seen = append(seen, node.ID)
		return nil
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []NodeID{"test:alice", "test:bob", "test:carol", "test:dave", largeID}, seen)
	require.Len(t, tx.snapshotLabelNodes, 1, "full replay should populate only the complete cache")
}

func TestTxReads_CommittedNodeCanUseCachedLabelPrefix(t *testing.T) {
	cached := &Node{ID: "test:cached", Labels: []string{"Person"}, Properties: map[string]any{"name": "Alice"}}
	tx := &BadgerTransaction{snapshotPrefixNodeByID: map[NodeID]*Node{cached.ID: cached}}

	got, err := tx.getCommittedNodeLocked(t.Context(), cached.ID)
	require.NoError(t, err)
	require.Equal(t, cached, got)
	require.NotSame(t, cached, got, "cached snapshot nodes must be copied before returning them to callers")
	got.Properties["name"] = "mutated"
	require.Equal(t, "Alice", cached.Properties["name"], "caller mutation must not alter the retained snapshot prefix")
}

func TestTxReads_EndpointPrefixNodeCacheIsBounded(t *testing.T) {
	tx := &BadgerTransaction{}
	for index := 0; index < maxSnapshotPrefixNodeCacheNodes+5; index++ {
		node := &Node{ID: NodeID(fmt.Sprintf("test:cached-%03d", index)), Labels: []string{"Person"}}
		require.NoError(t, tx.cacheSnapshotPrefixNodeByIDLocked(t.Context(), nil, node))
	}
	require.Len(t, tx.snapshotPrefixNodeByID, maxSnapshotPrefixNodeCacheNodes)
	require.NotContains(t, tx.snapshotPrefixNodeByID, NodeID("test:cached-000"), "oldest entries should be evicted first")
	require.Contains(t, tx.snapshotPrefixNodeByID, NodeID(fmt.Sprintf("test:cached-%03d", maxSnapshotPrefixNodeCacheNodes+4)))
	require.LessOrEqual(t, tx.snapshotPrefixNodeBytes, maxSnapshotPrefixNodeCacheBytes)
	require.Len(t, tx.snapshotPrefixNodeOrder, maxSnapshotPrefixNodeCacheNodes)
}

func TestTxReads_LabelCacheBoundPreservesSnapshotLabels(t *testing.T) {
	engine := newTestMemoryEngine(t)
	writer, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	for index := 0; index < maxSnapshotNodeLabelCacheNodes+2; index++ {
		_, err = writer.CreateNode(t.Context(), &Node{
			ID: NodeID(fmt.Sprintf("test:bounded-%05d", index)), Labels: []string{"Person"},
		})
		require.NoError(t, err)
	}
	require.NoError(t, writer.Commit())
	reader, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, reader.SetNamespace("test"))
	t.Cleanup(func() { _ = reader.Rollback() })
	var uncached NodeID
	for pass := 0; pass < 2; pass++ {
		visited := 0
		require.NoError(t, reader.StreamNodesByLabelProjected(context.Background(), "Person", []string{}, func(node *Node) error {
			visited++
			if _, cached := reader.snapshotNodeLabels[node.ID]; !cached {
				uncached = node.ID
			}
			return nil
		}))
		require.Equal(t, maxSnapshotNodeLabelCacheNodes+2, visited)
		require.Zero(t, len(reader.snapshotProjectedLabelNodes), "the completed projection should not bypass the transaction's node count bound")
		require.Len(t, reader.snapshotNodeLabels, maxSnapshotNodeLabelCacheNodes)
		require.Equal(t, maxSnapshotNodeLabelCacheNodes*len("Person"), reader.snapshotNodeLabelBytes)
	}
	require.NotEmpty(t, uncached)
	node, err := engine.GetNode(t.Context(), uncached)
	require.NoError(t, err)
	node.Labels = []string{"Changed"}
	require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	labels, err := reader.committedNodeLabelsLocked(t.Context(), uncached)
	require.NoError(t, err)
	require.Equal(t, []string{"Person"}, labels)
	require.NotContains(t, reader.snapshotNodeLabels, uncached)
}

func TestTxReads_PrefixAdmissionReusesValidatedSizes(t *testing.T) {
	transaction := &BadgerTransaction{}
	nodes := []*Node{
		{ID: "test:small", Labels: []string{"Person"}},
		{ID: "test:larger", Labels: []string{"Person", "Engineer"}, Properties: map[string]any{"name": "Alice"}},
	}
	require.NoError(t, transaction.storeSnapshotLabelPrefixLocked(t.Context(), nil, snapshotLabelCacheKey{projectionKey: "Person"}, nodes, true))
	require.Len(t, transaction.snapshotPrefixNodeByID, len(nodes))
	total := 0
	for _, node := range nodes {
		bytes, ok := snapshotLabelPrefixNodeBytes(node)
		require.True(t, ok)
		total += bytes
		require.Equal(t, bytes, transaction.snapshotPrefixNodeBytesByID[node.ID])
		copy, err := transaction.getCommittedNodeLocked(t.Context(), node.ID)
		require.NoError(t, err)
		require.Equal(t, node, copy)
		require.NotSame(t, node, copy)
	}
	require.Equal(t, total, transaction.snapshotPrefixNodeBytes)
	require.Equal(t, total, transaction.snapshotLabelPrefixBytes)
	require.NoError(t, transaction.storeSnapshotLabelPrefixLocked(t.Context(), nil, snapshotLabelCacheKey{projectionKey: "Other"}, nodes, true))
	require.Equal(t, total, transaction.snapshotPrefixNodeBytes)
	require.Len(t, transaction.snapshotPrefixNodeOrder, len(nodes))
}

func TestTxReads_PrefixAdmissionExcludesEmbeddingSidecars(t *testing.T) {
	engine := newTestEngine(t)
	node := &Node{ID: "test:sidecar", Labels: []string{"Person"}}
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	embeddings := [][]float32{{0.1, 0.2}}
	require.NoError(t, engine.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, engine, node.ID, embeddings, map[string]any{"has_embedding": true, "chunk_count": 1}, time.Time{})))
	transaction, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = transaction.Rollback() })
	require.NoError(t, transaction.storeSnapshotLabelPrefixLocked(t.Context(), transaction.snapshotTx, snapshotLabelCacheKey{projectionKey: "Person"}, []*Node{node}, true))
	require.Empty(t, transaction.snapshotLabelPrefixNodes)
	require.Empty(t, transaction.snapshotPrefixNodeByID)
	require.NoError(t, transaction.cacheSnapshotPrefixNodeByIDLocked(t.Context(), transaction.snapshotTx, node))
	require.Empty(t, transaction.snapshotPrefixNodeByID)
	stored, err := transaction.getCommittedNodeLocked(t.Context(), node.ID)
	require.NoError(t, err)
	require.Equal(t, embeddings, stored.ChunkEmbeddings)
}

func TestTxReads_GetNodeUsesUnprojectedSnapshotPrefix(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	t.Cleanup(func() { _ = tx.Rollback() })

	err = tx.StreamNodesByLabelProjected(context.Background(), "Person", nil, func(*Node) error {
		return ErrIterationStopped
	})
	require.ErrorIs(t, err, ErrIterationStopped)
	require.Len(t, tx.snapshotPrefixNodeByID, 1)

	first := tx.snapshotLabelPrefixNodes[snapshotLabelCacheKey{projectionKey: "Person"}][0]
	got, err := tx.GetNode(t.Context(), first.ID)
	require.NoError(t, err)
	require.Equal(t, first, got)
	require.NotSame(t, first, got)
	got.Properties["name"] = "caller mutation"
	gotAgain, err := tx.GetNode(t.Context(), first.ID)
	require.NoError(t, err)
	require.Equal(t, first.Properties["name"], gotAgain.Properties["name"])

	gotAgain.Properties["name"] = "pending update"
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: gotAgain, Policy: ClientNodeEdits}))
	pending, err := tx.GetNode(t.Context(), first.ID)
	require.NoError(t, err)
	require.Equal(t, "pending update", pending.Properties["name"], "pending state must take priority over the committed prefix cache")
	require.NoError(t, tx.DeleteGraphNode(t.Context(), first.ID, CascadeEdges))
	_, err = tx.GetNode(t.Context(), first.ID)
	require.ErrorIs(t, err, ErrNotFound, "deleted state must take priority over the committed prefix cache")
}

func TestTxReads_StreamNodesByLabelProjected_CachedReplayKeepsBeginSnapshot(t *testing.T) {
	engine := txReadFixture(t)
	reader, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, reader.SetNamespace("test"))
	t.Cleanup(func() { _ = reader.Rollback() })

	writer, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, writer.SetNamespace("test"))
	bob, err := writer.GetNode(t.Context(), "test:bob")
	require.NoError(t, err)
	bob.Properties["name"] = "Changed after reader began"
	require.NoError(t, writer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: bob, Policy: ClientNodeEdits}))
	require.NoError(t, writer.Commit())

	readNames := func() map[NodeID]string {
		t.Helper()
		names := make(map[NodeID]string)
		err := reader.StreamNodesByLabelProjected(context.Background(), "Person", []string{"name"}, func(node *Node) error {
			names[node.ID] = node.Properties["name"].(string)
			return nil
		})
		require.NoError(t, err)
		return names
	}
	require.Equal(t, "Bob", readNames()["test:bob"])
	require.Len(t, reader.snapshotProjectedLabelNodes, 1, "a completed projection should be reusable")
	require.Equal(t, "Bob", readNames()["test:bob"], "cached replay must retain the reader's begin snapshot")
	require.Len(t, reader.snapshotProjectedLabelNodes, 1, "an equivalent projection should reuse its cache entry")
}

func TestTxReads_GetEdge_Committed(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	got, err := tx.GetEdge(t.Context(), "test:e-knows-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, EdgeID("test:e-knows-1"), got.ID)
	require.Equal(t, NodeID("test:alice"), got.StartNode)
	require.Equal(t, NodeID("test:bob"), got.EndNode)
	require.Equal(t, "KNOWS", got.Type)
	require.Equal(t, int64(2020), got.Properties["since"])
}

func TestTxReads_GetEdge_PendingWriteVisible(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	// Stage a brand-new edge inside the open tx; GetEdge must read it
	// back via the pendingEdges fast path, not engine state.
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{
		ID: "test:e-pending", StartNode: "test:alice", EndNode: "test:dave",
		Type: "MENTIONS", Properties: map[string]any{"weight": 0.7},
	}))

	got, err := tx.GetEdge(t.Context(), "test:e-pending")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "MENTIONS", got.Type)
	require.Equal(t, 0.7, got.Properties["weight"])

	// Engine must NOT see it yet — the tx hasn't committed.
	_, err = engine.GetEdge(t.Context(), "test:e-pending")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestTxReads_GetEdge_DeletedReturnsNotFound(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	require.NoError(t, tx.DeleteEdge(t.Context(), "test:e-knows-1"))

	_, err = tx.GetEdge(t.Context(), "test:e-knows-1")
	require.ErrorIs(t, err, ErrNotFound)

	// Deleted edge is still visible to the engine until commit.
	committed, err := engine.GetEdge(t.Context(), "test:e-knows-1")
	require.NoError(t, err)
	require.NotNil(t, committed)
}

func TestTxReads_GetOutgoingEdges(t *testing.T) {
	tx := beginDirectionalReadFixture(t)

	out := readDirectionalEdges(t, tx, AdjacentEdgeRead{Node: "test:alice"})
	require.Equal(t, []string{"test:e-knows-1", "test:e-knows-2"}, edgeIDs(out))
	out[0].Type = "CALLER_MUTATION"
	out = readDirectionalEdges(t, tx, AdjacentEdgeRead{Node: "test:alice"})
	require.Equal(t, "KNOWS", out[0].Type, "mutating returned edge data must not corrupt the transaction snapshot cache")

	updated, err := tx.GetEdge(t.Context(), "test:e-knows-2")
	require.NoError(t, err)
	updated.EndNode = "test:dave"
	updated.Type = "MENTIONS"
	require.NoError(t, tx.UpdateEdge(t.Context(), EdgeUpdateRequest{After: updated}))
	out = readDirectionalEdges(t, tx, AdjacentEdgeRead{Node: "test:alice"})
	foundUpdated := findEdgeByID(out, "test:e-knows-2")
	require.NotNil(t, foundUpdated)
	require.Equal(t, NodeID("test:dave"), foundUpdated.EndNode, "pending edge update must override the cached committed edge")
	require.Equal(t, "MENTIONS", foundUpdated.Type)

	// Layer a pending edge from alice — must merge in.
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{
		ID: "test:e-new", StartNode: "test:alice", EndNode: "test:dave",
		Type: "MENTIONS", Properties: map[string]any{},
	}))
	require.NoError(t, tx.DeleteEdge(t.Context(), "test:e-knows-1"))
	out = readDirectionalEdges(t, tx, AdjacentEdgeRead{Node: "test:alice"})
	require.Equal(t, []string{"test:e-knows-2", "test:e-new"}, edgeIDs(out))

	// Pending edge from a different node must NOT show up under alice.
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{
		ID: "test:e-other", StartNode: "test:bob", EndNode: "test:dave",
		Type: "REFERS",
	}))
	out = readDirectionalEdges(t, tx, AdjacentEdgeRead{Node: "test:alice"})
	require.Equal(t, []string{"test:e-knows-2", "test:e-new"}, edgeIDs(out),
		"alice's outgoing must not include bob→dave")
}

func TestTxReads_GetIncomingEdges(t *testing.T) {
	tx := beginDirectionalReadFixture(t)

	in := readDirectionalEdges(t, tx, AdjacentEdgeRead{Direction: AdjacentIncoming, Node: "test:carol"})
	require.Equal(t, []string{"test:e-follows", "test:e-knows-2"}, edgeIDs(in))

	// alice has no incoming edges.
	in = readDirectionalEdges(t, tx, AdjacentEdgeRead{Direction: AdjacentIncoming, Node: "test:alice"})
	require.Empty(t, in)

	// Pending edge into alice — must show up in subsequent read.
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{
		ID: "test:e-incoming", StartNode: "test:dave", EndNode: "test:alice",
		Type: "MENTIONS",
	}))
	in = readDirectionalEdges(t, tx, AdjacentEdgeRead{Direction: AdjacentIncoming, Node: "test:alice"})
	require.Equal(t, []string{"test:e-incoming"}, edgeIDs(in))
}

func TestTxReads_GetEdgesBetween(t *testing.T) {
	tx := beginDirectionalReadFixture(t)

	// alice→bob has exactly one edge.
	got := readDirectionalEdges(t, tx, AdjacentEdgeRead{Direction: AdjacentBetween, Node: "test:alice", Other: "test:bob"})
	require.Equal(t, []string{"test:e-knows-1"}, edgeIDs(got))

	// bob→alice has none (directed).
	got = readDirectionalEdges(t, tx, AdjacentEdgeRead{Direction: AdjacentBetween, Node: "test:bob", Other: "test:alice"})
	require.Empty(t, got)

	// Add a second alice→bob edge as pending; the result must
	// include the committed one + the pending one but no dupes.
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{
		ID: "test:e-knows-3", StartNode: "test:alice", EndNode: "test:bob",
		Type: "RIVALS",
	}))
	got = readDirectionalEdges(t, tx, AdjacentEdgeRead{Direction: AdjacentBetween, Node: "test:alice", Other: "test:bob"})
	require.Equal(t, []string{"test:e-knows-1", "test:e-knows-3"}, edgeIDs(got))
}

func TestTxReads_GetEdgeBetween(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	// Type-filtered single lookup hits the committed KNOWS edge.
	got, err := tx.GetEdgeBetween(t.Context(), "test:alice", "test:bob", "KNOWS")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, EdgeID("test:e-knows-1"), got.ID)

	// Empty type matches anything between the pair (first hit wins);
	// we can only assert it returns SOME alice→bob edge.
	got, err = tx.GetEdgeBetween(t.Context(), "test:alice", "test:bob", "")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, NodeID("test:alice"), got.StartNode)
	require.Equal(t, NodeID("test:bob"), got.EndNode)

	// Wrong type → nil (not error).
	got, err = tx.GetEdgeBetween(t.Context(), "test:alice", "test:bob", "MENTIONS")
	require.NoError(t, err)
	require.Nil(t, got)

	// An unconnected pair in this transaction's namespace → nil.
	got, err = tx.GetEdgeBetween(t.Context(), "test:alice", "test:dave", "KNOWS")
	require.NoError(t, err)
	require.Nil(t, got)
	// Another namespace remains outside this transaction's read authority.
	got, err = tx.GetEdgeBetween(t.Context(), "test:alice", "other:doc", "KNOWS")
	require.ErrorIs(t, err, ErrCrossNamespaceTransaction)
	require.Nil(t, got)
}

func TestTxReads_GetEdgesByType(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	// Two committed KNOWS edges, no pending.
	knows, err := tx.GetEdgesByType(context.Background(), "KNOWS")
	require.NoError(t, err)
	require.Equal(t, []string{"test:e-knows-1", "test:e-knows-2"}, edgeIDs(knows))

	// FOLLOWS has exactly one.
	follows, err := tx.GetEdgesByType(context.Background(), "FOLLOWS")
	require.NoError(t, err)
	require.Equal(t, []string{"test:e-follows"}, edgeIDs(follows))

	// Layer a pending KNOWS edge — must merge in.
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{
		ID: "test:e-knows-pending", StartNode: "test:bob", EndNode: "test:dave",
		Type: "KNOWS",
	}))
	knows, err = tx.GetEdgesByType(context.Background(), "KNOWS")
	require.NoError(t, err)
	require.Equal(t, []string{
		"test:e-knows-1", "test:e-knows-2", "test:e-knows-pending",
	}, edgeIDs(knows))

	// Pending edge of a DIFFERENT type must NOT contaminate.
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{
		ID: "test:e-mentions", StartNode: "test:alice", EndNode: "test:dave",
		Type: "MENTIONS",
	}))
	knows, err = tx.GetEdgesByType(context.Background(), "KNOWS")
	require.NoError(t, err)
	require.NotContains(t, edgeIDs(knows), "test:e-mentions")

	// Empty type returns nothing (no edge has empty type).
	none, err := tx.GetEdgesByType(context.Background(), "NEVER")
	require.NoError(t, err)
	require.Empty(t, none)
}

func TestTxReads_GetNodesByLabel(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	people, err := tx.GetNodesByLabel(context.Background(), "Person")
	require.NoError(t, err)
	require.Equal(t, []string{
		"test:alice", "test:bob", "test:carol", "test:dave",
	}, nodeIDs(people))

	engineers, err := tx.GetNodesByLabel(context.Background(), "Engineer")
	require.NoError(t, err)
	require.Equal(t, []string{"test:alice"}, nodeIDs(engineers))
}

// Separate case: pending nodes must merge into label scans, deleted
// committed nodes must drop out, unknown labels return empty.
func TestTxReads_GetNodesByLabel_PendingNodeMerges(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	_, err = tx.CreateNode(t.Context(), &Node{
		ID: "test:eve", Labels: []string{"Person", "Designer"},
		Properties: map[string]any{},
	})
	require.NoError(t, err)

	people, err := tx.GetNodesByLabel(context.Background(), "Person")
	require.NoError(t, err)
	require.Equal(t, []string{
		"test:alice", "test:bob", "test:carol", "test:dave", "test:eve",
	}, nodeIDs(people))

	designers, err := tx.GetNodesByLabel(context.Background(), "Designer")
	require.NoError(t, err)
	require.Equal(t, []string{"test:eve"}, nodeIDs(designers))

	// Deleted committed node must drop out.
	require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:bob", CascadeEdges))
	people, err = tx.GetNodesByLabel(context.Background(), "Person")
	require.NoError(t, err)
	require.NotContains(t, nodeIDs(people), "test:bob")

	// Unknown label returns empty, not error.
	none, err := tx.GetNodesByLabel(context.Background(), "NoSuchLabel")
	require.NoError(t, err)
	require.Empty(t, none)
}

func TestTxReads_GetFirstNodeByLabel(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	got, err := tx.GetFirstNodeByLabel(t.Context(), "Engineer")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, NodeID("test:alice"), got.ID)

	// Multi-match: returns SOMETHING valid (first hit, not specified).
	got, err = tx.GetFirstNodeByLabel(t.Context(), "Person")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Contains(t, got.Labels, "Person")

	// No match → ErrNotFound, not silent nil.
	got, err = tx.GetFirstNodeByLabel(t.Context(), "NoSuchLabel")
	require.ErrorIs(t, err, ErrNotFound)
	require.Nil(t, got)
}

func TestTxReads_AllNodes(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	all, err := tx.AllNodes(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{
		"other:doc", "test:alice", "test:bob", "test:carol", "test:dave",
	}, nodeIDs(all))

	// Pending node added, deleted node removed, both reflected.
	_, err = tx.CreateNode(t.Context(), &Node{
		ID: "test:eve", Labels: []string{"Person"}, Properties: map[string]any{},
	})
	require.NoError(t, err)
	require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:dave", CascadeEdges))

	all, err = tx.AllNodes(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{
		"other:doc", "test:alice", "test:bob", "test:carol", "test:eve",
	}, nodeIDs(all))
}

func TestTxReads_MergePendingNodesLocked(t *testing.T) {
	committedNode := &Node{ID: "test:alice", Labels: []string{"Person"}, Properties: map[string]any{"name": "Alice"}}
	deletedNode := &Node{ID: "test:bob", Labels: []string{"Person"}, Properties: map[string]any{"name": "Bob"}}
	otherNode := &Node{ID: "test:doc", Labels: []string{"Document"}, Properties: map[string]any{"title": "Spec"}}
	pendingReplacement := &Node{ID: "test:alice", Labels: []string{"Person", "Engineer"}, Properties: map[string]any{"name": "Alice v2"}}
	pendingIncluded := &Node{ID: "test:carol", Labels: []string{"Person"}, Properties: map[string]any{"name": "Carol"}}
	pendingExcluded := &Node{ID: "test:draft", Labels: []string{"Draft"}, Properties: map[string]any{"name": "Draft"}}

	tx := &BadgerTransaction{engine: newTestMemoryEngine(t).BadgerEngine,
		Status: TxStatusActive,
		pendingNodes: map[NodeID]*Node{
			pendingReplacement.ID: pendingReplacement,
			pendingIncluded.ID:    pendingIncluded,
			pendingExcluded.ID:    pendingExcluded,
		},
		deletedNodes: map[NodeID]struct{}{
			deletedNode.ID: {},
		},
	}

	merged, err := tx.mergePendingNodesLocked(context.Background(), []*Node{nil, committedNode, deletedNode, otherNode}, func(node *Node) bool {
		if node == nil {
			return false
		}
		for _, label := range node.Labels {
			if label == "Person" {
				return true
			}
		}
		return false
	})
	require.NoError(t, err)

	require.Equal(t, []string{"test:alice", "test:carol"}, nodeIDs(merged))
	require.Equal(t, []string{"Person", "Engineer"}, merged[0].Labels)
	require.Equal(t, "Alice v2", merged[0].Properties["name"])

	merged[0].Labels[0] = "Mutated"
	merged[0].Properties["name"] = "mutated"
	require.Equal(t, []string{"Person", "Engineer"}, pendingReplacement.Labels)
	require.Equal(t, "Alice v2", pendingReplacement.Properties["name"])
	require.Equal(t, []string{"Person"}, committedNode.Labels)
	require.Equal(t, "Alice", committedNode.Properties["name"])
}

func TestTxReads_MergePendingEdgesLocked(t *testing.T) {
	committedEdge := &Edge{ID: "test:e1", StartNode: "test:alice", EndNode: "test:bob", Type: "KNOWS", Properties: map[string]any{"since": int64(2020)}}
	deletedEdge := &Edge{ID: "test:e2", StartNode: "test:alice", EndNode: "test:carol", Type: "KNOWS", Properties: map[string]any{"since": int64(2021)}}
	pendingReplacement := &Edge{ID: "test:e1", StartNode: "test:alice", EndNode: "test:bob", Type: "KNOWS", Properties: map[string]any{"since": int64(2024)}}
	pendingIncluded := &Edge{ID: "test:e3", StartNode: "test:bob", EndNode: "test:dave", Type: "KNOWS", Properties: map[string]any{"since": int64(2025)}}
	pendingExcluded := &Edge{ID: "test:e4", StartNode: "test:bob", EndNode: "test:dave", Type: "FOLLOWS", Properties: map[string]any{"since": int64(2026)}}

	tx := &BadgerTransaction{engine: newTestMemoryEngine(t).BadgerEngine,
		Status: TxStatusActive,
		pendingEdges: map[EdgeID]*Edge{
			pendingReplacement.ID: pendingReplacement,
			pendingIncluded.ID:    pendingIncluded,
			pendingExcluded.ID:    pendingExcluded,
		},
		deletedEdges: map[EdgeID]struct{}{
			deletedEdge.ID: {},
		},
	}

	merged, err := tx.mergePendingEdgesLocked(context.Background(), []*Edge{nil, committedEdge, deletedEdge}, func(edge *Edge) bool {
		return edge != nil && edge.Type == "KNOWS"
	})
	require.NoError(t, err)

	require.Equal(t, []string{"test:e1", "test:e3"}, edgeIDs(merged))
	require.Equal(t, int64(2024), merged[0].Properties["since"])

	merged[0].Properties["since"] = int64(9999)
	require.Equal(t, int64(2024), pendingReplacement.Properties["since"])
	require.Equal(t, int64(2020), committedEdge.Properties["since"])
}

func TestTxReads_AllNodes_ClosedTransactionReturnsError(t *testing.T) {
	tx := &BadgerTransaction{Status: TxStatusCommitted}
	nodes, err := tx.AllNodes(context.Background())
	require.ErrorIs(t, err, ErrTransactionClosed)
	require.Nil(t, nodes)
}

// benchmarkTxReadsMergePendingNodes times mergePendingNodesLocked over 512
// committed Person nodes. pendingNodes builds the overlay before the timer
// starts and is nil for the committed-only case.
func benchmarkTxReadsMergePendingNodes(b *testing.B, pendingNodes func() map[NodeID]*Node) {
	b.Helper()
	committed := make([]*Node, 512)
	for i := range committed {
		committed[i] = &Node{ID: NodeID("test:n" + strconv.Itoa(i)), Labels: []string{"Person"}}
	}
	var overlay map[NodeID]*Node
	if pendingNodes != nil {
		overlay = pendingNodes()
	}
	tx := &BadgerTransaction{engine: newTestMemoryEngine(b).BadgerEngine, Status: TxStatusActive, pendingNodes: overlay}
	include := func(node *Node) bool { return node != nil && len(node.Labels) > 0 && node.Labels[0] == "Person" }
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got, err := tx.mergePendingNodesLocked(context.Background(), committed, include); err != nil || len(got) != 512 {
			b.Fatalf("expected 512 nodes, got %d (err %v)", len(got), err)
		}
	}
}

// pendingNodeOverlay replaces the first 64 committed Person nodes with pending
// Person/Engineer replacements.
func pendingNodeOverlay() map[NodeID]*Node {
	pending := make(map[NodeID]*Node, 64)
	for i := 0; i < 64; i++ {
		id := NodeID("test:n" + strconv.Itoa(i))
		pending[id] = &Node{ID: id, Labels: []string{"Person", "Engineer"}}
	}
	return pending
}

func BenchmarkTxReads_MergePendingNodesLocked(b *testing.B) {
	for _, test := range []struct {
		name         string
		pendingNodes func() map[NodeID]*Node
	}{
		{name: "committed_512_without_pending_overlay"},
		{name: "committed_512_with_pending_overlay", pendingNodes: pendingNodeOverlay},
	} {
		b.Run(test.name, func(b *testing.B) {
			benchmarkTxReadsMergePendingNodes(b, test.pendingNodes)
		})
	}
}

func BenchmarkTxReads_MergePendingEdgesLocked_WithOverlay(b *testing.B) {
	committed := make([]*Edge, 512)
	pending := make(map[EdgeID]*Edge, 64)
	for i := range committed {
		committed[i] = &Edge{ID: EdgeID("test:e" + strconv.Itoa(i)), StartNode: "test:a", EndNode: "test:b", Type: "KNOWS"}
	}
	for i := 0; i < 64; i++ {
		id := EdgeID("test:e" + strconv.Itoa(i))
		pending[id] = &Edge{ID: id, StartNode: "test:a", EndNode: "test:b", Type: "KNOWS"}
	}
	tx := &BadgerTransaction{engine: newTestMemoryEngine(b).BadgerEngine, Status: TxStatusActive, pendingEdges: pending}
	include := func(edge *Edge) bool { return edge != nil && edge.Type == "KNOWS" }
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got, err := tx.mergePendingEdgesLocked(context.Background(), committed, include); err != nil || len(got) != 512 {
			b.Fatalf("expected 512 edges, got %d (err %v)", len(got), err)
		}
	}
}

func TestTxReads_BulkCreateEdges_Success(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	// Mix: one committed-endpoint pair, one with a pending start node,
	// one with a pending end node. The shared existence cache must
	// handle all three.
	_, err = tx.CreateNode(t.Context(), &Node{
		ID: "test:eve", Labels: []string{"Person"}, Properties: map[string]any{},
	})
	require.NoError(t, err)

	require.NoError(t, tx.BulkCreateEdges(t.Context(), []*Edge{
		{ID: "test:e-bulk-1", StartNode: "test:alice", EndNode: "test:bob", Type: "BULK"},
		{ID: "test:e-bulk-2", StartNode: "test:eve", EndNode: "test:bob", Type: "BULK"},
		{ID: "test:e-bulk-3", StartNode: "test:alice", EndNode: "test:eve", Type: "BULK"},
	}))

	got, err := tx.GetEdgesByType(context.Background(), "BULK")
	require.NoError(t, err)
	require.Equal(t, []string{
		"test:e-bulk-1", "test:e-bulk-2", "test:e-bulk-3",
	}, edgeIDs(got))

	// Each one round-trips.
	for _, id := range []EdgeID{"test:e-bulk-1", "test:e-bulk-2", "test:e-bulk-3"} {
		e, err := tx.GetEdge(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, "BULK", e.Type)
	}

	// Empty input is a no-op (not an error).
	require.NoError(t, tx.BulkCreateEdges(t.Context(), nil))
	require.NoError(t, tx.BulkCreateEdges(t.Context(), []*Edge{}))
}

func TestTxReads_BulkEdgeReservationPreservesStagedWrites(t *testing.T) {
	for _, mode := range []struct {
		name     string
		buffered bool
	}{
		{name: "direct"},
		{name: "write-behind", buffered: true},
	} {
		for _, batch := range []struct {
			name           string
			withProperties bool
		}{
			{name: "immediate", withProperties: true},
			{name: "deferred"},
		} {
			t.Run(mode.name+"/"+batch.name, func(t *testing.T) {
				ctx := t.Context()
				engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{synchronous: !mode.buffered})
				createEdgeEndpoints(t, engine)
				require.NoError(t, engine.FlushWriteBehind(ctx))
				tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, tx.SetImplicit(true))
				prior := &Node{ID: "test:prior", Properties: map[string]any{"value": int64(7)}}
				_, err = tx.CreateNode(ctx, prior)
				require.NoError(t, err)

				const edgeCount = 128
				edges := make([]*Edge, edgeCount)
				for i := range edges {
					edges[i] = &Edge{ID: EdgeID("test:reserved-" + strconv.Itoa(i)), StartNode: prior.ID, EndNode: "test:b", Type: "RESERVED"}
					if batch.withProperties {
						edges[i].Properties = map[string]any{"position": int64(i)}
					}
				}
				require.NoError(t, tx.BulkCreateEdges(ctx, edges))
				require.NoError(t, tx.Commit())
				require.NoError(t, engine.FlushWriteBehind(ctx))

				got, err := engine.GetNode(ctx, prior.ID)
				require.NoError(t, err)
				require.Equal(t, prior.Properties, got.Properties)
				indexed, err := engine.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: prior.ID, Direction: AdjacentOutgoing})
				require.NoError(t, err)
				require.Len(t, indexed, edgeCount)
				for _, want := range edges {
					stored, err := engine.GetEdge(ctx, want.ID)
					require.NoError(t, err)
					require.Equal(t, want.StartNode, stored.StartNode)
					require.Equal(t, want.EndNode, stored.EndNode)
					require.Equal(t, want.Type, stored.Type)
					if batch.withProperties {
						require.Equal(t, want.Properties, stored.Properties)
					} else {
						require.Empty(t, stored.Properties)
					}
				}
			})
		}
	}
}

func TestTxReads_BulkCreateEdges_FailsOnMissingEndpoint(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	err = tx.BulkCreateEdges(t.Context(), []*Edge{
		{ID: "test:e-bulk-bad", StartNode: "test:alice", EndNode: "test:nobody", Type: "BULK"},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "test:nobody")
	require.Contains(t, err.Error(), "does not exist")

	err = tx.BulkCreateEdges(t.Context(), []*Edge{
		{ID: "test:e-bulk-bad-2", StartNode: "test:nobody", EndNode: "test:alice", Type: "BULK"},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "test:nobody")
}

func TestTxReads_BulkCreateEdges_RejectsDuplicate(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	// Same ID staged twice in the same call.
	err = tx.BulkCreateEdges(t.Context(), []*Edge{
		{ID: "test:e-dup", StartNode: "test:alice", EndNode: "test:bob", Type: "DUP"},
		{ID: "test:e-dup", StartNode: "test:alice", EndNode: "test:bob", Type: "DUP"},
	})
	require.ErrorIs(t, err, ErrAlreadyExists)
}

func TestTxReads_BulkCreateEdges_RejectsInvalidInput(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	require.ErrorIs(t,
		tx.BulkCreateEdges(t.Context(), []*Edge{nil}),
		ErrInvalidData,
	)
	require.ErrorIs(t,
		tx.BulkCreateEdges(t.Context(), []*Edge{{StartNode: "test:alice", EndNode: "test:bob", Type: "X"}}),
		ErrInvalidID,
	)
}

func TestTxReads_SetImplicit(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	require.NoError(t, tx.SetImplicit(true))
	require.Equal(t, CommitModeImplicit, tx.commitMode, "SetImplicit(true) must flip the flag")

	require.NoError(t, tx.SetImplicit(false))
	require.Equal(t, CommitModeExplicit, tx.commitMode, "SetImplicit(false) must clear the flag")

	// Closed transaction rejects further config changes.
	require.NoError(t, tx.Rollback())
	err = tx.SetImplicit(true)
	require.Error(t, err, "SetImplicit on closed tx must fail")
}

// TestTxReads_CreateEdgeSingleAndBulkAgree pins that a transaction creates
// edges one at a time and in bulk with the same checks (#683, #547): the same
// error for a nil edge and an empty ID, the lifecycle check even for an empty
// batch, and a rejected edge leaves the batch's earlier edges unbuffered.
func TestTxReads_CreateEdgeSingleAndBulkAgree(t *testing.T) {
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	require.ErrorIs(t, tx.CreateEdge(t.Context(), nil), ErrInvalidData)
	require.ErrorIs(t, tx.BulkCreateEdges(t.Context(), []*Edge{nil}), ErrInvalidData)
	require.ErrorIs(t, tx.CreateEdge(t.Context(), &Edge{StartNode: "test:alice", EndNode: "test:bob", Type: "X"}), ErrInvalidID)

	// The second edge's missing endpoint rejects the batch: the first edge
	// is not buffered.
	err = tx.BulkCreateEdges(t.Context(), []*Edge{
		{ID: "test:e-ok", StartNode: "test:alice", EndNode: "test:bob", Type: "OK"},
		{ID: "test:e-bad", StartNode: "test:alice", EndNode: "test:nobody", Type: "BAD"},
	})
	require.Error(t, err)
	_, err = tx.GetEdge(t.Context(), "test:e-ok")
	require.ErrorIs(t, err, ErrNotFound)

	// After the transaction ends, an empty batch reports it like any other.
	require.NoError(t, tx.Rollback())
	require.Error(t, tx.BulkCreateEdges(t.Context(), nil))
}

// readDirectionalEdges reads one transaction edge-read and returns its edges.
func readDirectionalEdges(t *testing.T, tx *BadgerTransaction, request AdjacentEdgeRead) []*Edge {
	t.Helper()
	edges, err := tx.ReadEdges(context.Background(), request)
	require.NoError(t, err)
	return edges
}

// beginDirectionalReadFixture retains the committed graph and rollback lifetime
// shared by outgoing, incoming and endpoint-pair read controls.
func beginDirectionalReadFixture(t *testing.T) *BadgerTransaction {
	t.Helper()
	engine := txReadFixture(t)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}
