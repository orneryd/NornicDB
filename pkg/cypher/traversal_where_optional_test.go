package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestTraversalWhere_NotRelationshipPattern tests MATCH (n)-[r:TYPE]->(ph) WHERE n.prop = $ AND NOT (n)-[:OTHER]->()
// so that relationship-pattern WHERE works in the traversal path (e.g. head-only OrderStatus).
func TestTraversalWhere_NotRelationshipPattern(t *testing.T) {
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, "db")
	exec := NewStorageExecutor(store)
	ctx := context.Background()

	// OrderStatus with no SUPERSEDED_BY
	o := &storage.Node{
		ID:     "ord-1",
		Labels: []string{"OrderStatus"},
		Properties: map[string]interface{}{
			"userId":  "u1",
			"orderId": "ord-1",
		},
	}
	_, err := store.CreateNode(t.Context(), o)
	require.NoError(t, err)

	ph := &storage.Node{
		ID:         "ph-1",
		Labels:     []string{"Pharmacy"},
		Properties: map[string]interface{}{"id": "ph-1"},
	}
	_, err = store.CreateNode(t.Context(), ph)
	require.NoError(t, err)

	edge := &storage.Edge{ID: "e1", Type: "FILLED_AT", StartNode: o.ID, EndNode: ph.ID, Properties: map[string]interface{}{}}
	require.NoError(t, store.CreateEdge(t.Context(), edge))

	// Traversal query with WHERE: n.userId = 'u1' AND NOT (n)-[:SUPERSEDED_BY]->()
	query := `MATCH (n:OrderStatus)-[:FILLED_AT]->(ph:Pharmacy) WHERE n.userId = 'u1' AND NOT (n)-[:SUPERSEDED_BY]->() RETURN n.orderId AS orderId, ph.id AS pharmacyId`
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1, "WHERE NOT (n)-[:SUPERSEDED_BY]->() should pass for head node")
	require.Equal(t, "ord-1", rowStringAny(result.Rows[0][0]))
	require.Equal(t, "ph-1", rowStringAny(result.Rows[0][1]))
}

// TestTraversalWhere_NotRelationshipPattern_FiltersOut tests that when the node HAS the relationship,
// NOT (n)-[:X]->() filters the row out.
func TestTraversalWhere_NotRelationshipPattern_FiltersOut(t *testing.T) {
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, "db")
	exec := NewStorageExecutor(store)
	ctx := context.Background()

	o := &storage.Node{
		ID:         "ord-2",
		Labels:     []string{"OrderStatus"},
		Properties: map[string]interface{}{"userId": "u1", "orderId": "ord-2"},
	}
	_, err := store.CreateNode(t.Context(), o)
	require.NoError(t, err)

	ph := &storage.Node{ID: "ph-2", Labels: []string{"Pharmacy"}, Properties: map[string]interface{}{"id": "ph-2"}}
	_, err = store.CreateNode(t.Context(), ph)
	require.NoError(t, err)

	// This order HAS SUPERSEDED_BY (superseded by another node)
	sup := &storage.Node{ID: "ord-2-new", Labels: []string{"OrderStatus"}, Properties: map[string]interface{}{}}
	_, err = store.CreateNode(t.Context(), sup)
	require.NoError(t, err)

	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "e1", Type: "FILLED_AT", StartNode: o.ID, EndNode: ph.ID, Properties: map[string]interface{}{}}))
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "e2", Type: "SUPERSEDED_BY", StartNode: o.ID, EndNode: sup.ID, Properties: map[string]interface{}{}}))

	query := `MATCH (n:OrderStatus)-[:FILLED_AT]->(ph:Pharmacy) WHERE n.userId = 'u1' AND NOT (n)-[:SUPERSEDED_BY]->() RETURN n.orderId AS orderId, ph.id AS pharmacyId`
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 0, "WHERE NOT (n)-[:SUPERSEDED_BY]->() should filter out superseded nodes")
}

func TestTraversalStartPropertyScanPushdown_Equality(t *testing.T) {
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, "db")
	exec := NewStorageExecutor(store)

	// Two starts share same label; only one matches WHERE equality.
	_, err := store.CreateNode(t.Context(), &storage.Node{
		ID:     "o-1",
		Labels: []string{"OriginalText"},
		Properties: map[string]interface{}{
			"originalText": "Get it delivered",
		},
	})
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{
		ID:     "o-2",
		Labels: []string{"OriginalText"},
		Properties: map[string]interface{}{
			"originalText": "Different",
		},
	})
	require.NoError(t, err)

	nodes, used, err := exec.tryCollectNodesFromStartPropertyScan(
		context.Background(),
		nodePatternInfo{variable: "node", labels: []string{"OriginalText"}},
		"node.originalText = 'Get it delivered'",
	)
	require.NoError(t, err)
	require.True(t, used)
	require.Len(t, nodes, 1)
	require.Equal(t, storage.NodeID("o-1"), nodes[0].ID)
}

func TestTraversalStartPropertyScanPushdown_IsNotNull(t *testing.T) {
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, "db")
	exec := NewStorageExecutor(store)

	_, err := store.CreateNode(t.Context(), &storage.Node{
		ID:     "o-1",
		Labels: []string{"OriginalText"},
		Properties: map[string]interface{}{
			"sourceId": "s1",
		},
	})
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{
		ID:         "o-2",
		Labels:     []string{"OriginalText"},
		Properties: map[string]interface{}{},
	})
	require.NoError(t, err)

	nodes, used, err := exec.tryCollectNodesFromStartPropertyScan(
		context.Background(),
		nodePatternInfo{variable: "node", labels: []string{"OriginalText"}},
		"node.sourceId IS NOT NULL",
	)
	require.NoError(t, err)
	require.True(t, used)
	require.Len(t, nodes, 1)
	require.Equal(t, storage.NodeID("o-1"), nodes[0].ID)
}

func TestTraversalStartPropertyScanPushdown_Coalesce(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		ctx := t.Context()
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "db")
		spy := &adjacencyReadSpy{Engine: store}
		exec := NewStorageExecutor(spy)
		_, err := exec.Execute(ctx, `CREATE (a:GraphNode {id:'a', document_id:'d1000007'}),
		(b:GraphNode {id:'b', document_id:'other'}), (c:GraphNode {id:'c'}),
		(h:GraphNode {id:'h', document_id:'source'}),
		(h)-[:RELATES]->(a), (h)-[:RELATES]->(b), (h)-[:RELATES]->(c)`, nil)
		require.NoError(t, err)
		const query = `MATCH (n:GraphNode)<-[:RELATES]-(h:GraphNode) WHERE coalesce(n.document_id, '') = $document RETURN n.id AS id, h.id AS h ORDER BY id`

		for _, tc := range []struct {
			name     string
			document any
			rows     [][]any
		}{
			{"matching property", "d1000007", [][]any{{"a", "h"}}},
			{"missing property", "", [][]any{{"c", "h"}}},
			{"no starts", "absent", nil},
			{"null comparison", nil, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spy.reset()
				result, err := exec.Execute(ctx, query, map[string]any{"document": tc.document})
				require.NoError(t, err)
				require.Len(t, result.Rows, len(tc.rows))
				if len(tc.rows) > 0 {
					require.Equal(t, tc.rows, result.Rows)
				}
				require.Equal(t, len(tc.rows), spy.calls, "only qualifying starts should read adjacency")
				require.Equal(t, len(tc.rows), spy.entries)
			})
		}
		spy.reset()
		profile, err := exec.Execute(ctx, "PROFILE "+query+" LIMIT 1", map[string]any{"document": "other"})
		require.NoError(t, err)
		require.Equal(t, [][]any{{"b", "h"}}, profile.Rows)
		scan := planOperatorOfType(executionPlanFromResult(t, profile).Root, "NodeByLabelScan")
		require.NotNil(t, scan)
		require.Equal(t, int64(4), scan.ActualRows, "PROFILE counts all scanned starts, even those rejected before expansion")
		require.Equal(t, 1, spy.calls)
		// The fallback reads the far endpoint, so it has to run on the path.
		joined, err := exec.Execute(ctx, `MATCH (n:GraphNode)<-[:RELATES]-(h:GraphNode) WHERE coalesce(n.document_id, h.id) = 'h' RETURN n.id`, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{"c"}}, joined.Rows)
	})
}

func TestTraversalStartPropertyScanPushdown_UnsafeOperands(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "db"))
	pattern := nodePatternInfo{variable: "n", labels: []string{"GraphNode"}}
	for _, where := range []string{
		"coalesce(n.k, rand()) = 1",
		"coalesce(n.k, 1 / 0) = 1",
		"coalesce(n.k, '') = h.id",
		"coalesce(n.k, r.weight) = 0",
		"coalesce(n.k.inner, '') = 'x'",
		"coalesce(n.k, '') = 'x' OR h.id = 'h'",
		"coalesce(n.k, '') = 'x' AND EXISTS { MATCH (n)-->() }",
		"coalesce(n.k, '') =~ 'x'",
		"coalesce(n, '') = 'x'",
	} {
		_, used, err := exec.tryCollectNodesFromStartPropertyScan(t.Context(), pattern, where)
		require.NoError(t, err)
		require.False(t, used, where)
	}
}
