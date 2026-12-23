package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// The engine's bulk operations commit as one transaction: of any size, all
// or nothing, with the transaction's checks (#703).

func bulkTestNodes(n int, prefix string) []*Node {
	nodes := make([]*Node, n)
	for i := range nodes {
		nodes[i] = &Node{ID: NodeID(fmt.Sprintf("test:%s-%d", prefix, i)), Labels: []string{"Bulk"}, Properties: map[string]any{"i": int64(i), "pad": "0123456789abcdef"}}
	}
	return nodes
}

func bulkTestEdges(n int, prefix string, nodes []*Node) []*Edge {
	edges := make([]*Edge, n)
	for i := range edges {
		edges[i] = &Edge{ID: EdgeID(fmt.Sprintf("test:%s-%d", prefix, i)), StartNode: nodes[i%len(nodes)].ID, EndNode: nodes[(i+1)%len(nodes)].ID, Type: "BULK"}
	}
	return edges
}

func requireBulkCounts(t *testing.T, engine *BadgerEngine, nodes, edges int64) {
	t.Helper()
	nodeCount, err := engine.NodeCount(t.Context())
	require.NoError(t, err)
	require.Equal(t, nodes, nodeCount)
	edgeCount, err := engine.EdgeCount(t.Context())
	require.NoError(t, err)
	require.Equal(t, edges, edgeCount)
}

func TestBulkOperations_BeyondOneBatchSurviveReopen(t *testing.T) {
	dir := t.TempDir()
	engine := openLargeCommitTestEngine(t, dir)
	batches := countBatches(t)

	const n = 6000
	nodes := bulkTestNodes(n, "bn")
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	require.Greater(t, batches.Load(), int64(1), "the node create must have needed several Badger batches")
	edges := bulkTestEdges(n, "be", nodes)
	batches.Store(0)
	require.NoError(t, engine.BulkCreateEdges(t.Context(), edges))
	require.Greater(t, batches.Load(), int64(1), "the edge create must have needed several Badger batches")
	requireBulkCounts(t, engine, n, n)
	requireNoLargeCommitIntent(t, engine)

	require.NoError(t, engine.Close())
	engine = openLargeCommitTestEngine(t, dir)
	defer engine.Close()
	requireBulkCounts(t, engine, n, n)
	byLabel, err := engine.GetNodesByLabel(context.Background(), "Bulk")
	require.NoError(t, err)
	require.Len(t, byLabel, n)
	out, err := engine.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Node: nodes[n/2].ID})
	require.NoError(t, err)
	require.Len(t, out, 1)

	edgeIDs := make([]EdgeID, 0, n/2)
	for _, edge := range edges[:n/2] {
		edgeIDs = append(edgeIDs, edge.ID)
	}
	batches.Store(0)
	require.NoError(t, engine.BulkDeleteEdges(t.Context(), edgeIDs))
	require.Greater(t, batches.Load(), int64(1))
	requireBulkCounts(t, engine, n, n-n/2)

	nodeIDs := make([]NodeID, 0, n)
	for _, node := range nodes {
		nodeIDs = append(nodeIDs, node.ID)
	}
	batches.Store(0)
	require.NoError(t, engine.BulkDeleteNodes(t.Context(), nodeIDs))
	require.Greater(t, batches.Load(), int64(1))
	requireBulkCounts(t, engine, 0, 0)
	requireNoLargeCommitIntent(t, engine)
}

func TestBulkCreate_RejectedItemWritesNothing(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()

	existing := bulkTestNodes(2, "existing")
	require.NoError(t, engine.BulkCreateNodes(t.Context(), existing))
	require.NoError(t, engine.BulkCreateEdges(t.Context(), bulkTestEdges(1, "existing-e", existing)))

	// The rejected item comes last, after enough writes for several batches.
	nodes := append(bulkTestNodes(6000, "rejected"), existing[1])
	require.ErrorIs(t, engine.BulkCreateNodes(t.Context(), nodes), ErrAlreadyExists)
	requireBulkCounts(t, engine, 2, 1)

	edges := append(bulkTestEdges(6000, "rejected-e", existing), &Edge{ID: "test:existing-e-0", StartNode: existing[0].ID, EndNode: existing[1].ID, Type: "BULK"})
	require.ErrorIs(t, engine.BulkCreateEdges(t.Context(), edges), ErrAlreadyExists, "an edge ID that is already committed is rejected")
	requireBulkCounts(t, engine, 2, 1)

	edges[len(edges)-1] = &Edge{ID: "test:dangling", StartNode: existing[0].ID, EndNode: "test:missing", Type: "BULK"}
	err := engine.BulkCreateEdges(t.Context(), edges)
	require.ErrorIs(t, err, ErrNotFound)
	require.ErrorContains(t, err, "end node test:missing does not exist")
	requireBulkCounts(t, engine, 2, 1)
}

func TestBulkDelete_SkipsMissingAndRepeatedIDs(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()

	nodes := bulkTestNodes(4, "del")
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	edges := bulkTestEdges(4, "del-e", nodes)
	require.NoError(t, engine.BulkCreateEdges(t.Context(), edges))

	require.NoError(t, engine.BulkDeleteEdges(t.Context(), []EdgeID{edges[0].ID, edges[0].ID, "", "test:no-such-edge"}))
	requireBulkCounts(t, engine, 4, 3)

	// Deleting a node removes its relationships; a repeated ID counts once.
	require.NoError(t, engine.BulkDeleteNodes(t.Context(), []NodeID{nodes[2].ID, nodes[2].ID, "", "test:no-such-node"}))
	requireBulkCounts(t, engine, 3, 1)
	_, err := engine.GetEdge(t.Context(), edges[3].ID)
	require.NoError(t, err, "the relationship between the remaining nodes stays")
}

func TestBulkCreateNodes_IndexesNodesWaitingForEmbedding(t *testing.T) {
	engine := newTestBadgerEngineForPending(t)
	nodes := []*Node{
		{ID: NodeID(prefixTestID("bulk-pending")), Labels: []string{"Doc"}, Properties: map[string]any{"text": "a"}},
		{ID: NodeID(prefixTestID("bulk-embedded")), Labels: []string{"Doc"}, Properties: map[string]any{"text": "b"}, ChunkEmbeddings: [][]float32{{0.1, 0.2}}},
	}
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	require.Equal(t, 1, engine.PendingEmbeddingsCount(), "a bulk-created node is queued for embedding as a created node is")
	found := requireEmbeddingCandidate(t, engine.FindNodeNeedingEmbedding)
	require.NotNil(t, found)
	require.Equal(t, nodes[0].ID, found.ID)
}

func TestBulkOperations_ClosedEngine(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	require.NoError(t, engine.Close())
	// No namespace to load: the transaction itself reports the closed engine.
	require.ErrorIs(t, engine.BulkDeleteEdges(t.Context(), []EdgeID{""}), ErrStorageClosed)
	require.ErrorIs(t, engine.BulkDeleteNodes(t.Context(), []NodeID{"test:n"}), ErrStorageClosed)
}

func TestEncodeFailuresAreLocalized(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	nodes := bulkTestNodes(2, "enc")
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	bad := map[string]any{"bad": make(chan int)}

	edge := &Edge{ID: "test:enc-e", StartNode: nodes[0].ID, EndNode: nodes[1].ID, Type: "R", Properties: bad}
	require.ErrorContains(t, engine.CreateEdge(t.Context(), edge), "failed to encode edge")
	edge.Properties = nil
	require.NoError(t, engine.CreateEdge(t.Context(), edge))
	edge.Properties = bad
	require.ErrorContains(t, engine.UpdateEdge(t.Context(), EdgeUpdateRequest{After: edge}), "failed to encode edge")

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.ErrorContains(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: nodes[0].ID, Labels: []string{"Bulk"}, Properties: bad}, Policy: ClientNodeEdits}), "failed to encode node")
	require.ErrorContains(t, tx.CreateEdge(t.Context(), &Edge{ID: "test:enc-e2", StartNode: nodes[0].ID, EndNode: nodes[1].ID, Type: "R", Properties: bad}), "failed to encode edge")
	require.ErrorContains(t, tx.UpdateEdge(t.Context(), EdgeUpdateRequest{After: &Edge{ID: edge.ID, StartNode: nodes[0].ID, EndNode: nodes[1].ID, Type: "R", Properties: bad}}), "failed to encode edge")
}

func TestTransactionEdgeIDChecks(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	nodes := bulkTestNodes(2, "chk")
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	existing := &Edge{ID: "test:chk-e", StartNode: nodes[0].ID, EndNode: nodes[1].ID, Type: "R"}
	require.NoError(t, engine.BulkCreateEdges(t.Context(), []*Edge{existing}))

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	// An edge the transaction deleted can be created again with its ID.
	require.NoError(t, tx.DeleteEdge(t.Context(), existing.ID))
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{ID: existing.ID, StartNode: nodes[1].ID, EndNode: nodes[0].ID, Type: "R"}))
	// Generated IDs skip the read when the transaction asks for it.
	require.NoError(t, tx.SetValidationSetting(SkipCreateCommitHeadReload, true))
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{ID: "test:550e8400-e29b-41d4-a716-446655440000", StartNode: nodes[0].ID, EndNode: nodes[1].ID, Type: "R"}))
	// Moving an edge to a missing endpoint is not found.
	err = tx.UpdateEdge(t.Context(), EdgeUpdateRequest{After: &Edge{ID: "test:550e8400-e29b-41d4-a716-446655440000", StartNode: "test:missing", EndNode: nodes[0].ID, Type: "R"}})
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, tx.Commit())
	requireBulkCounts(t, engine, 2, 2)

}

func TestEngineWriteUnits(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	failure := errors.New("unit failed")
	err := engine.commitEngineWrite(context.Background(), nil, engineWriteOptions{units: []func(txn *badger.Txn) error{
		func(txn *badger.Txn) error { return txn.Set([]byte("unit-a"), []byte("a")) },
		func(*badger.Txn) error { return failure },
	}})
	require.ErrorIs(t, err, failure)
	require.NoError(t, engine.withView(func(txn *badger.Txn) error {
		_, err := txn.Get([]byte("unit-a"))
		require.ErrorIs(t, err, badger.ErrKeyNotFound, "a failed write commits none of its units")
		return nil
	}))
	// Nothing stored and nothing to store is not a write.
	require.NoError(t, engine.commitEngineWrite(t.Context(), func(cw *commitWriter) error {
		return cw.replaceEmbeddingRange("test:no-chunks", nil, nil)
	}))
}

type failingBulkEngine struct {
	Engine
	nodesErr, edgesErr error
}

func (e *failingBulkEngine) BulkCreateNodes(ctx context.Context, nodes []*Node) error {
	if e.nodesErr != nil {
		return e.nodesErr
	}
	return e.Engine.BulkCreateNodes(ctx, nodes)
}

func (e *failingBulkEngine) BulkCreateEdges(ctx context.Context, edges []*Edge) error {
	if e.edgesErr != nil {
		return e.edgesErr
	}
	return e.Engine.BulkCreateEdges(ctx, edges)
}

func TestRecoveryReportsBulkWriteFailures(t *testing.T) {
	failure := errors.New("bulk write failed")
	snapshot := func() *Snapshot {
		return &Snapshot{
			Nodes: []*Node{{ID: "test:a"}, {ID: "test:b"}},
			Edges: []*Edge{{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "R"}},
		}
	}
	engine := newTestMemoryEngine(t)
	defer engine.Close()
	err := restoreLegacySnapshot(t.Context(), &failingBulkEngine{Engine: engine, nodesErr: failure}, snapshot())
	require.ErrorIs(t, err, failure)
	require.ErrorContains(t, err, "failed to restore nodes")
	err = restoreLegacySnapshot(t.Context(), &failingBulkEngine{Engine: engine, edgesErr: failure}, snapshot())
	require.ErrorIs(t, err, failure)
	require.ErrorContains(t, err, "failed to restore edges")

	visitor := newRecoverySnapshotVisitor(&failingBulkEngine{Engine: engine, edgesErr: failure}, 10)
	visitor.edges = append(visitor.edges, &Edge{ID: "test:e2", StartNode: "test:a", EndNode: "test:b", Type: "R"})
	require.ErrorIs(t, visitor.Flush(t.Context()), failure)
}

func TestBulkNamedVectorCacheAdmission(t *testing.T) {
	dir := t.TempDir()
	engine := openLargeCommitTestEngine(t, dir)
	defer func() { require.NoError(t, engine.Close()) }()
	ctx := t.Context()
	nodes := bulkTestNodes(3, "named")
	for i, n := range nodes[:2] {
		n.NamedEmbeddings = map[string][]float32{"default": {float32(i + 1), 2, 3}}
	}
	cached := func(id NodeID) bool {
		engine.nodeCacheMu.RLock()
		defer engine.nodeCacheMu.RUnlock()
		return engine.nodeCache[id] != nil
	}
	require.NoError(t, engine.BulkCreateNodes(ctx, nodes))
	require.False(t, cached(nodes[0].ID))
	require.False(t, cached(nodes[1].ID))
	require.True(t, cached(nodes[2].ID))
	// Index refresh must still see the authoritative value without filling
	// either level of the read cache as a side effect.
	refresh := WithoutNodeCacheAdmission(ctx)
	for _, n := range nodes[:2] {
		got, err := engine.GetNode(refresh, n.ID)
		require.NoError(t, err)
		require.Equal(t, n.NamedEmbeddings, got.NamedEmbeddings)
		require.False(t, cached(n.ID))
		engine.nodeBodyCacheMu.Lock()
		_, present := engine.nodeBodyCache[n.ID]
		engine.nodeBodyCacheMu.Unlock()
		require.False(t, present)
	}
	first, err := engine.GetNode(ctx, nodes[0].ID)
	require.NoError(t, err)
	require.True(t, cached(nodes[0].ID))
	first.NamedEmbeddings["default"][0] = 77
	next, err := engine.GetNode(ctx, nodes[0].ID)
	require.NoError(t, err)
	require.Equal(t, []float32{1, 2, 3}, next.NamedEmbeddings["default"])
	require.False(t, cached(nodes[1].ID))
	require.NoError(t, engine.Close())
	engine = openLargeCommitTestEngine(t, dir)
	for i, n := range nodes[:2] {
		got, err := engine.GetNode(ctx, n.ID)
		require.NoError(t, err)
		require.Equal(t, []float32{float32(i + 1), 2, 3}, got.NamedEmbeddings["default"])
	}
}
