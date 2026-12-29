package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type groupedTraversalSelectionProbe struct {
	*storage.NamespacedEngine
	selections int
	typeScans  []string
}

func (p *groupedTraversalSelectionProbe) QueryNodeSelectionOwner() storage.Engine { return p }

func (p *groupedTraversalSelectionProbe) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	p.selections++
	return p.NamespacedEngine.ReadNodeSelection(ctx, selection, visit)
}

func (p *groupedTraversalSelectionProbe) StreamEdgesByType(ctx context.Context, kind string, visit func(*storage.Edge) error) error {
	p.typeScans = append(p.typeScans, kind)
	return p.NamespacedEngine.StreamEdgesByType(ctx, kind, visit)
}

type groupedTraversalPolicyProbe struct {
	*groupedTraversalSelectionProbe
	hidden storage.NodeID
}

func (p *groupedTraversalPolicyProbe) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if id == p.hidden {
		return nil, storage.ErrNotFound
	}
	return p.NamespacedEngine.GetQueryNode(ctx, id)
}

func TestGroupedTraversalBatchesNativeEndpointsWithoutBypassingWrapperVisibility(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		store := &groupedTraversalSelectionProbe{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test")}
		exec := NewStorageExecutor(store)
		_, err := exec.Execute(ctx, "CREATE (a:Source {key:'a'}), (b:Visible {key:'b'}), (c:Hidden {key:'c'}), (a)-[:R {qty:2}]->(b), (a)-[:R {qty:2}]->(c)", nil)
		require.NoError(t, err)
		hidden, err := exec.Execute(ctx, "MATCH (c:Hidden) RETURN c", nil)
		require.NoError(t, err)
		require.Len(t, hidden.Rows, 1)
		hiddenID := hidden.Rows[0][0].(*storage.Node).ID

		const query = "MATCH ()-[r:R]->() RETURN r.qty AS qty, count(r) AS n ORDER BY qty"
		result, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(2), int64(2)}}, result.Rows)
		require.Positive(t, store.selections, "the canonical grouped read should batch endpoints")

		store.selections = 0
		result, err = exec.Execute(ctx, "MATCH ()-[r:R]->() WITH r.qty AS qty, count(r) AS n RETURN qty, n ORDER BY qty", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(2), int64(2)}}, result.Rows)
		require.Positive(t, store.selections, "WITH grouping should also consume a native endpoint batch")

		store.selections = 0
		policy := &groupedTraversalPolicyProbe{groupedTraversalSelectionProbe: store, hidden: hiddenID}
		require.False(t, storage.SupportsQueryNodeSelection(policy), "embedding a forwarding wrapper does not certify visibility")
		result, err = NewStorageExecutor(policy).Execute(ctx, query, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(2), int64(1)}}, result.Rows)
		require.Zero(t, store.selections, "the policy's point reader must decide endpoint visibility")
	})
}

func TestGroupedFixedChainStreamsAndBatchesAcrossFrontiers(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		store := &groupedTraversalSelectionProbe{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test")}
		exec := NewStorageExecutor(store)
		for _, query := range []string{
			"UNWIND range(1, 32) AS i CREATE (:Root {key:i})",
			"UNWIND range(1, 128) AS i CREATE (:Mid {key:i})",
			"MATCH (a:Root), (m:Mid) CREATE (a)-[:A]->(m)",
			"MATCH (m:Mid) CREATE (m)-[:B]->(:Leaf {bucket:m.key % 2})",
		} {
			_, err := exec.Execute(ctx, query, nil)
			require.NoError(t, err, query)
		}
		store.selections, store.typeScans = 0, nil

		const query = "MATCH (:Root)-[:A]->(m:Mid)-[:B]->(b:Leaf) RETURN b.bucket AS bucket, count(*) AS paths, count(DISTINCT m) AS mids ORDER BY bucket"
		result, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(0), int64(2048), int64(64)}, {int64(1), int64(2048), int64(64)}}, result.Rows)
		require.Greater(t, store.selections, 1, "the chain should batch nodes across several windows")
		require.Equal(t, []string{"B"}, store.typeScans, "broad second hop should scan the type only once")

		// A typed edge used by the first hop cannot also satisfy the second
		// hop of the same path, even though a different path can reuse it.
		result, err = exec.Execute(ctx, "MATCH (a:Root)-[:A]->(m:Mid)<-[:A]-(b:Root) RETURN count(*)", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(32 * 128 * 31)}}, result.Rows)
	})
}

func TestGroupedOptionalFrontiersPreserveNullRows(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		store := &groupedTraversalSelectionProbe{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test")}
		exec := NewStorageExecutor(store)
		for _, query := range []string{
			"UNWIND range(1, 64) AS i CREATE (:Product {odd:i % 2})",
			"MATCH (p:Product) WHERE p.odd = 0 CREATE (:Order)-[:ORDERS]->(p), (:Order)-[:ORDERS]->(p)",
		} {
			_, err := exec.Execute(ctx, query, nil)
			require.NoError(t, err, query)
		}
		store.selections = 0
		result, err := exec.Execute(ctx, "MATCH (p:Product) OPTIONAL MATCH (o:Order)-[r:ORDERS]->(p) RETURN p.odd AS odd, count(*) AS rows, count(o) AS orders, count(r) AS lines ORDER BY odd", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(0), int64(64), int64(64), int64(64)}, {int64(1), int64(32), int64(0), int64(0)}}, result.Rows)
		require.Positive(t, store.selections)
	})
}

func TestChainFrontierDropsPreloadedAdjacencyAfterPublish(t *testing.T) {
	ctx := t.Context()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test")
	exec := NewStorageExecutor(store)
	result, err := exec.Execute(ctx, "CREATE (a:Root)-[r:R]->(:Leaf) RETURN a, r", nil)
	require.NoError(t, err)
	root := result.Rows[0][0].(*storage.Node)
	edge := result.Rows[0][1].(*storage.Edge)
	match := &TraversalMatch{endpointProperties: []string{}}
	frontier := chainFrontier{
		ctx: ctx, executor: exec, match: match, store: store, adjoin: storage.AdjacentOutgoing,
		read: TraversalContext{cancelCtx: ctx, relTypes: []string{"R"}, maxHops: 1, relationshipsNeedOnlyHeaders: true},
	}
	require.True(t, frontier.preload(4096))
	require.Len(t, frontier.typeEdges[root.Identity()], 1)

	require.NoError(t, store.DeleteEdge(ctx, edge.ID))
	nodes := make([]*storage.Node, 32)
	for index := range nodes {
		nodes[index] = root
	}
	loaded, valid := frontier.load(initialChainPaths(nodes))
	require.True(t, valid)
	require.Equal(t, len(nodes), loaded)
	require.Nil(t, frontier.typeEdges)
	require.Contains(t, match.pinnedByStart, root.Identity())
	require.Empty(t, match.pinnedByStart[root.Identity()])
}
