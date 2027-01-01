package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type groupedTraversalSelectionProbe struct {
	*storage.NamespacedEngine
	selections      int
	sourceEstimate  int64
	lastEstimate    int
	typeScans       []string
	leafReads       int
	beforeSelection func()
}

func (p *groupedTraversalSelectionProbe) QueryNodeSelectionOwner() storage.Engine { return p }

func (p *groupedTraversalSelectionProbe) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	p.selections++
	p.lastEstimate = selection.EstimatedPopulation
	if p.beforeSelection != nil {
		p.beforeSelection()
	}
	if len(selection.Properties) == 1 && selection.Properties[0] == "bucket" {
		p.leafReads += len(selection.IDs)
	}
	return p.NamespacedEngine.ReadNodeSelection(ctx, selection, visit)
}

func TestChainFrontierReselectsMemoHitsAfterPublishDuringBatch(t *testing.T) {
	ctx := t.Context()
	store := &groupedTraversalSelectionProbe{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test")}
	exec := NewStorageExecutor(store)
	result, err := exec.Execute(ctx, `CREATE (a:Root)-[:R]->(b:Leaf {bucket:1}), (c:Root)-[:R]->(d:Leaf {bucket:3}) RETURN a,b,c,d`, nil)
	require.NoError(t, err)
	root, leaf := result.Rows[0][0].(*storage.Node), result.Rows[0][1].(*storage.Node)
	otherRoot, otherLeaf := result.Rows[0][2].(*storage.Node), result.Rows[0][3].(*storage.Node)
	revision, available, err := storage.ReadGraphMutationVersion(store)
	require.NoError(t, err)
	require.True(t, available)
	memo := &traversalEndpointMemo{store: store, revision: revision, left: 4096, nodes: make(map[storage.NodeID]*storage.Node)}
	match := &TraversalMatch{endpointMemo: memo, endpointProperties: []string{"bucket"}}
	frontier := chainFrontier{
		ctx: ctx, executor: exec, match: match, store: store, adjoin: storage.AdjacentOutgoing,
		read: TraversalContext{cancelCtx: ctx, relTypes: []string{"R"}, maxHops: 1, relationshipsNeedOnlyHeaders: true},
	}
	nodes := make([]*storage.Node, 32)
	for index := range nodes {
		nodes[index] = root
	}
	loaded, valid := frontier.load(initialChainPaths(nodes))
	require.True(t, valid)
	require.Equal(t, len(nodes), loaded)
	require.Equal(t, int64(1), memo.nodes[leaf.ID].Properties["bucket"])

	nodes[len(nodes)-1] = otherRoot
	store.beforeSelection = func() {
		store.beforeSelection = nil
		_, err := exec.Execute(ctx, "MATCH (b:Leaf {bucket:1}) SET b.bucket=2", nil)
		require.NoError(t, err)
	}
	loaded, valid = frontier.load(initialChainPaths(nodes))
	require.True(t, valid)
	require.Equal(t, len(nodes), loaded)
	require.Empty(t, memo.nodes)
	require.Equal(t, 3, store.selections, "the mixed window should be read again after the write")
	require.Equal(t, int64(2), match.endpointBatch[leaf.ID].Properties["bucket"])
	require.Equal(t, int64(3), match.endpointBatch[otherLeaf.ID].Properties["bucket"])
}

func (p *groupedTraversalSelectionProbe) ReadCountStore(ctx context.Context, request storage.CountStoreReadRequest) (storage.CountStoreRead, error) {
	if p.sourceEstimate > 0 && request.Estimate && request.Kind == storage.CountStoreNodesByLabel && request.Name == "Source" {
		return storage.CountStoreRead{Count: p.sourceEstimate, DescribesRows: true}, nil
	}
	return p.NamespacedEngine.ReadCountStore(ctx, request)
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
		require.Equal(t, 128, store.leafReads, "repeated leaf endpoints should be selected once across stable windows")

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
	result, err := exec.Execute(ctx, "CREATE (a:Root)-[r:R]->(b:Leaf {bucket:1}) RETURN a, r, b", nil)
	require.NoError(t, err)
	root := result.Rows[0][0].(*storage.Node)
	edge := result.Rows[0][1].(*storage.Edge)
	leaf := result.Rows[0][2].(*storage.Node)
	revision, available, err := storage.ReadGraphMutationVersion(store)
	require.NoError(t, err)
	require.True(t, available)
	memo := &traversalEndpointMemo{store: store, revision: revision, left: 4096, nodes: make(map[storage.NodeID]*storage.Node)}
	match := &TraversalMatch{endpointProperties: []string{"bucket"}, endpointMemo: memo}
	frontier := chainFrontier{
		ctx: ctx, executor: exec, match: match, store: store, adjoin: storage.AdjacentOutgoing,
		read: TraversalContext{cancelCtx: ctx, relTypes: []string{"R"}, maxHops: 1, relationshipsNeedOnlyHeaders: true},
	}
	require.True(t, frontier.preload(4096))
	require.Len(t, frontier.typeEdges[root.Identity()], 1)

	nodes := make([]*storage.Node, 32)
	for index := range nodes {
		nodes[index] = root
	}
	paths := initialChainPaths(nodes)
	loaded, valid := frontier.load(paths)
	require.True(t, valid)
	require.Equal(t, len(nodes), loaded)
	require.Equal(t, int64(1), memo.nodes[leaf.ID].Properties["bucket"])

	_, err = exec.Execute(ctx, "MATCH (b:Leaf) SET b.bucket=2", nil)
	require.NoError(t, err)
	loaded, valid = frontier.load(paths)
	require.True(t, valid)
	require.Equal(t, len(nodes), loaded)
	require.Empty(t, memo.nodes)
	require.Equal(t, int64(2), match.endpointBatch[leaf.ID].Properties["bucket"])

	require.NoError(t, store.DeleteEdge(ctx, edge.ID))
	loaded, valid = frontier.load(paths)
	require.True(t, valid)
	require.Equal(t, len(nodes), loaded)
	require.Nil(t, frontier.typeEdges)
	require.Contains(t, match.pinnedByStart, root.Identity())
	require.Empty(t, match.pinnedByStart[root.Identity()])
}

func TestLabelSeededGroupingBatchesEndpoints(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		store := &groupedTraversalSelectionProbe{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test")}
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
		seed, err := exec.Execute(ctx, "CREATE (a:Source {key:'a'}), (b:Visible {key:'b'}), (c:Hidden {key:'c'}), (a)-[:R {qty:2}]->(b), (a)-[:R {qty:3}]->(c) RETURN c", nil)
		require.NoError(t, err)
		require.Len(t, seed.Rows, 1)
		hidden := seed.Rows[0][0].(*storage.Node).ID

		const outgoing = "MATCH (a:Source)-[r:R]->(b) RETURN a.key AS key, sum(r.qty) AS qty, count(b) AS n ORDER BY key"
		const incoming = "MATCH (b:Visible)<-[r:R]-(a:Source) RETURN b.key AS key, sum(r.qty) AS qty, count(a) AS n ORDER BY key"
		for _, tc := range []struct {
			query string
			row   []any
		}{
			{outgoing, []any{"a", int64(5), int64(2)}},
			{incoming, []any{"b", int64(2), int64(1)}},
		} {
			store.selections, store.typeScans = 0, nil
			got, err := exec.Execute(ctx, tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{tc.row}, got.Rows)
			require.Positive(t, store.selections, "a selective label seed should feed a projected endpoint batch")
			require.Empty(t, store.typeScans, "the label seed should still own candidate selection")
			require.Zero(t, store.lastEstimate)
		}

		// The planner sees a broad source label even though each batch is small.
		store.sourceEstimate = 20_000
		got, err := exec.Execute(ctx, outgoing, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{"a", int64(5), int64(2)}}, got.Rows)
		require.Equal(t, int(store.sourceEstimate), store.lastEstimate)

		store.selections = 0
		policy := &groupedTraversalPolicyProbe{groupedTraversalSelectionProbe: store, hidden: hidden}
		got, err = NewStorageExecutor(policy).Execute(ctx, outgoing, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{"a", int64(2), int64(1)}}, got.Rows)
		require.Zero(t, store.selections, "the wrapper's policy must decide endpoint visibility")
	})
}

func TestGroupedOrderByProjectedAliasesPreservesWindow(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test"))
		_, err := exec.Execute(ctx, "CREATE (:Rank {k:'a'}), (:Rank {k:'a'}), (:Rank {k:'b'}), (:Rank {k:'b'}), (:Rank {k:'c'}), (:Rank)", nil)
		require.NoError(t, err)
		for _, order := range []string{"total DESC, k ASC", "total + 0 DESC, k ASC"} {
			rows, err := exec.Execute(ctx, "MATCH (n:Rank) RETURN n.k AS k, count(n) AS total ORDER BY "+order+" SKIP 1 LIMIT 3", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"b", int64(2)}, {"c", int64(1)}, {nil, int64(1)}}, rows.Rows)
		}
	})
}

func TestReturnOrdersByProjectedAliasesWithSkipAndLimit(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"), QueryCachePolicy{MaxEntries: 0})
		for _, order := range []string{"total DESC, k ASC", "total + 0 DESC, k ASC"} {
			rows, err := exec.Execute(ctx,
				"UNWIND [{k:'a', n:2}, {k:'b', n:2}, {k:'c', n:1}, {n:1}] AS input "+
					"RETURN input.k AS k, input.n AS total ORDER BY "+order+" SKIP 1 LIMIT 3", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"b", int64(2)}, {"c", int64(1)}, {nil, int64(1)}}, rows.Rows)
		}
	})
}

func TestSmallProjectedOrderWindowPreservesEarlierTies(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"), QueryCachePolicy{MaxEntries: 0})
		for _, query := range []string{
			"UNWIND range(0,255) AS i RETURN i, CASE WHEN i % 9 = 0 THEN null ELSE i % 13 END AS rating ORDER BY rating DESC",
			"UNWIND range(0,255) AS i RETURN i, i % 13 AS rating, count(*) AS n ORDER BY rating DESC, n ASC",
		} {
			full, err := exec.Execute(ctx, query, nil)
			require.NoError(t, err)
			require.Len(t, full.Rows, 256)
			cut, err := exec.Execute(ctx, query+" SKIP 3 LIMIT 17", nil)
			require.NoError(t, err)
			require.Equal(t, full.Rows[3:20], cut.Rows)
		}
	})
}
func TestBroadGroupingReusesProjectedEndpointsBetweenWindows(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		store := &groupedTraversalSelectionProbe{
			NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test"),
			sourceEstimate:   20_000,
		}
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
		for _, query := range []string{
			"CREATE (:Source), (:Leaf {bucket:1})",
			"MATCH (a:Source), (b:Leaf) UNWIND range(1, 1025) AS i CREATE (a)-[:R {qty:i}]->(b)",
		} {
			_, err := exec.Execute(ctx, query, nil)
			require.NoError(t, err)
		}
		store.selections, store.typeScans = 0, nil
		result, err := exec.Execute(ctx, "MATCH (:Source)-[r:R]->(b) RETURN b.bucket AS bucket, sum(r.qty) AS qty, count(r) AS n ORDER BY bucket", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(1), int64(525825), int64(1025)}}, result.Rows)
		require.Equal(t, []string{"R"}, store.typeScans)
		require.Equal(t, 1, store.selections, "the same endpoint projection should answer all three windows")
	})
}

func TestUnlabelledGroupedTraversalReusesEndpointsBetweenWindows(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		ctx := t.Context()
		store := &groupedTraversalSelectionProbe{
			NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test"),
		}
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
		for _, stmt := range []string{
			"CREATE (:Origin), (:Destination)",
			"MATCH (a:Origin), (b:Destination) UNWIND range(1,8193) AS i CREATE (a)-[:R {qty:i % 3}]->(b)",
		} {
			_, err := exec.Execute(ctx, stmt, nil)
			require.NoError(t, err)
		}

		store.selections, store.typeScans = 0, nil
		result, err := exec.Execute(ctx, "MATCH ()-[r:R]->() RETURN r.qty AS qty, count(r) AS n ORDER BY qty", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(0), int64(2731)}, {int64(1), int64(2731)}, {int64(2), int64(2731)}}, result.Rows)
		require.Equal(t, []string{"R"}, store.typeScans)
		require.Equal(t, 8193, store.lastEstimate)
		require.Equal(t, 1, store.selections, "unchanged endpoint headers should answer all windows")
	})
}

func TestGroupedReturnBorrowsOnlyTemporaryRelationshipProperties(t *testing.T) {
	for _, tc := range []struct {
		returnClause string
		want         bool
	}{
		{"RETURN c.name AS category, sum(p.cost * r.units) AS revenue ORDER BY revenue DESC, category", true},
		{"RETURN r.units AS units, count(*) AS lines ORDER BY units", true},
		{"RETURN c.name AS category, sum(p.cost * r.units) + r.units AS revenue", false},
		{"RETURN c.name AS category, sum(r.units) AS revenue ORDER BY r.units", false},
		{"RETURN r, sum(r.units) AS revenue", false},
		{"RETURN c.name AS category, collect(properties(r)) AS lines, sum(r.units) AS revenue", false},
		{"RETURN c.name AS category, count(DISTINCT r) AS lines, sum(r.units) AS revenue", false},
	} {
		t.Run(tc.returnClause, func(t *testing.T) {
			clauses, ok := pipelineClausesFor(t.Context(), tc.returnClause)
			require.True(t, ok)
			require.Equal(t, tc.want, groupedReturnConsumesEdgeProperties(t.Context(), clauses, "r"))
		})
	}
}

// Grouping consumes projected endpoints and relationships before advancing its
// window. Direct transactions keep their read cut, and write-behind transactions
// follow the current committed graph.
func TestGroupedChainProjectionAcrossPeerCommit(t *testing.T) {
	withCypherParsers(t, func(t *testing.T) {
		for _, mode := range []struct {
			name        string
			writeBehind bool
		}{{name: "direct"}, {name: "write-behind", writeBehind: true}} {
			t.Run(mode.name, func(t *testing.T) {
				ctx := t.Context()
				store := newCDCSnapshotStore(t, mode.writeBehind)
				reader, peer := NewStorageExecutor(store), NewStorageExecutor(store)
				const query = "MATCH (a:Root)-[:A]->(m:Mid)-[r:B]->(:Leaf) RETURN a.bucket AS bucket, sum(m.cost * r.units) AS total, count(*) AS paths ORDER BY bucket"
				execute := func(exec *StorageExecutor, text string) [][]any {
					result, err := exec.Execute(ctx, text, nil)
					require.NoError(t, err, text)
					return result.Rows
				}
				execute(peer, "UNWIND range(1, 128) AS i CREATE (:Root {bucket:i % 2})-[:A]->(:Mid {cost:2})-[:B {units:3}]->(:Leaf {key:i})")
				before := [][]any{{int64(0), int64(384), int64(64)}, {int64(1), int64(384), int64(64)}}
				require.Equal(t, before, execute(peer, query))

				execute(reader, "BEGIN")
				t.Cleanup(func() {
					_, _ = reader.Execute(context.Background(), "ROLLBACK", nil)
				})
				execute(peer, "MATCH (m:Mid)-[r:B]->(l:Leaf) WHERE l.key <= 64 SET m.cost = 7, r.units = 5")
				execute(peer, "MATCH (l:Leaf) WHERE l.key > 96 DETACH DELETE l")

				after := [][]any{{int64(0), int64(1216), int64(48)}, {int64(1), int64(1216), int64(48)}}
				want := before
				if mode.writeBehind {
					want = after
				}
				require.Equal(t, want, execute(reader, query))
				execute(reader, "ROLLBACK")
				require.Equal(t, after, execute(peer, query))
			})
		}
	})
}
