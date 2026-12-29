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
}

func (p *groupedTraversalSelectionProbe) QueryNodeSelectionOwner() storage.Engine { return p }

func (p *groupedTraversalSelectionProbe) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	p.selections++
	return p.NamespacedEngine.ReadNodeSelection(ctx, selection, visit)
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
		policy := &groupedTraversalPolicyProbe{groupedTraversalSelectionProbe: store, hidden: hiddenID}
		require.False(t, storage.SupportsQueryNodeSelection(policy), "embedding a forwarding wrapper does not certify visibility")
		result, err = NewStorageExecutor(policy).Execute(ctx, query, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(2), int64(1)}}, result.Rows)
		require.Zero(t, store.selections, "the policy's point reader must decide endpoint visibility")
	})
}
