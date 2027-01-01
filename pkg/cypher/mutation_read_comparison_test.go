package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationReadComparisonAdapterKeepsCanonicalCut(t *testing.T) {
	ctx := t.Context()
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, "tenant")
	for _, node := range []*storage.Node{
		{ID: "a", Labels: []string{"Counted"}, Properties: map[string]any{"score": int64(0)}},
		{ID: "b", Labels: []string{"End"}},
	} {
		_, err := store.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	_, err := storage.NewNamespacedEngine(base, "other").CreateNode(ctx, &storage.Node{ID: "secret", Labels: []string{"Counted"}})
	require.NoError(t, err)
	writer := NewStorageExecutor(store)
	_, err = writer.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	original, ok := nativeTransactionView(writer.getStorage(ctx))
	require.True(t, ok)
	pinned, err := original.GetNode(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, int64(0), pinned.Properties["score"])
	phase, err := original.tx.CaptureMutationReadPhase(ctx, []string{"score"}, []string{}, nil, nil)
	require.NoError(t, err)
	defer phase.Close()

	peer := NewStorageExecutor(store)
	_, err = peer.Execute(ctx, "MATCH (n:Counted) SET n.score=5", nil)
	require.NoError(t, err)
	_, err = store.CreateNode(ctx, &storage.Node{ID: "fresh", Labels: []string{"Counted"}})
	require.NoError(t, err)
	require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "first", StartNode: "a", EndNode: "b", Type: "R"}))
	err = original.tx.WithMutationReadComparison(ctx, nil, nil, func(comparison *storage.MutationReadComparison) error {
		_, err := store.CreateNode(ctx, &storage.Node{ID: "later", Labels: []string{"Counted"}})
		require.NoError(t, err)
		require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "later", StartNode: "a", EndNode: "b", Type: "R"}))
		return writer.withMutationReadComparisonPhase(ctx, comparison, phase, func(inner context.Context, read *StorageExecutor) error {
			view := read.getStorage(inner)
			actual, err := view.GetNode(inner, "a")
			require.NoError(t, err)
			require.Equal(t, int64(5), actual.Properties["score"])
			require.Equal(t, storage.NodeID("a"), actual.ID)
			counter, ok := view.(storage.LabelStatsEngine)
			require.True(t, ok)
			count, err := counter.NodeCountByLabel(inner, "Counted")
			require.NoError(t, err)
			require.Equal(t, int64(2), count)
			out, err := view.GetOutDegree(inner, "a")
			require.NoError(t, err)
			require.Equal(t, 1, out, "degree must use captured adjacency, not the live underlying engine")
			in, err := view.GetInDegree(inner, "b")
			require.NoError(t, err)
			require.Equal(t, 1, in)
			wrapper, ok := nativeTransactionView(view)
			require.True(t, ok)
			var ids []storage.NodeID
			require.NoError(t, wrapper.ForEachNodeIDByLabel(inner, "Counted", func(id storage.NodeID) bool {
				ids = append(ids, id)
				return true
			}))
			require.ElementsMatch(t, []storage.NodeID{"a", "fresh"}, ids)
			require.Nil(t, wrapper.owner, "a comparison view has no fabricated user transaction controller")
			require.True(t, wrapper.certifiesNativeReadCut())
			require.Nil(t, storage.MutationReadScopeOf(inner))
			require.Nil(t, read.txContext)
			require.Nil(t, read.cache)
			return nil
		})
	})
	require.NoError(t, err)
	pinned, err = original.GetNode(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, int64(0), pinned.Properties["score"], "the original pinned view did not advance")
}

func TestMutationReadComparisonAdapterKeepsRestrictedGraph(t *testing.T) {
	ctx := t.Context()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
	for _, node := range []*storage.Node{
		{ID: "a", Labels: []string{"Visible"}, Properties: map[string]any{"score": int64(0), "secret": "private"}},
		{ID: "b", Labels: []string{"Visible"}},
		{ID: "hidden", Labels: []string{"Hidden"}},
	} {
		_, err := store.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	for _, edge := range []*storage.Edge{
		{ID: "visible", StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"score": int64(7), "secret": "private"}},
		{ID: "hidden_type", StartNode: "a", EndNode: "b", Type: "Hidden"},
		{ID: "hidden_endpoint", StartNode: "a", EndNode: "hidden", Type: "R"},
	} {
		require.NoError(t, store.CreateEdge(ctx, edge))
	}
	restricted := rightsContext(t, ctx,
		auth.FineGrainedEntitlement{ID: "hidden-node", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Hidden"}}},
		auth.FineGrainedEntitlement{ID: "hidden-edge", Action: "graph.relationship.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Types: []string{"Hidden"}}},
		auth.FineGrainedEntitlement{ID: "node-secret", Action: "graph.node.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"secret"}}},
		auth.FineGrainedEntitlement{ID: "edge-secret", Action: "graph.relationship.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Properties: []string{"secret"}}},
	)
	writer := NewStorageExecutor(store)
	_, err := writer.Execute(restricted, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	original, ok := nativeTransactionView(writer.getStorage(restricted))
	require.True(t, ok)
	originalScope := &storage.MutationReadScope{Names: &storage.MutationReadNames{Properties: []string{"score"}}}
	restricted = storage.WithMutationReadScope(restricted, originalScope)
	end := original.BeginMutationReads(nil)
	pinned, err := original.GetNode(restricted, "a")
	require.NoError(t, err)
	originalHandout := storage.MutationReadOf(pinned, nil)
	require.NotNil(t, originalHandout)
	phase, err := original.tx.CaptureMutationReadPhase(restricted, nil, nil, nil, nil)
	require.NoError(t, err)
	defer phase.Close()
	peer := NewStorageExecutor(store)
	_, err = peer.Execute(ctx, "MATCH (n:Visible) WHERE n.score IS NOT NULL SET n.score=5", nil)
	require.NoError(t, err)
	err = original.tx.WithMutationReadComparison(restricted, nil, nil, func(comparison *storage.MutationReadComparison) error {
		for _, executor := range []*StorageExecutor{writer, writer.throughRightsView(auth.FineGrainedRequestFromContext(restricted), original, "tenant")} {
			err := executor.withMutationReadComparisonPhase(restricted, comparison, phase, func(inner context.Context, read *StorageExecutor) error {
				graph := read.getStorage(inner)
				visible, err := graph.GetNode(inner, "a")
				require.NoError(t, err)
				require.Equal(t, int64(5), visible.Properties["score"])
				require.NotContains(t, visible.Properties, "secret")
				_, err = graph.GetNode(inner, "hidden")
				require.ErrorIs(t, err, storage.ErrNotFound)
				edge, err := graph.GetEdge(inner, "visible")
				require.NoError(t, err)
				require.Equal(t, int64(7), edge.Properties["score"])
				require.NotContains(t, edge.Properties, "secret")
				for _, id := range []storage.EdgeID{"hidden_type", "hidden_endpoint"} {
					_, err := graph.GetEdge(inner, id)
					require.ErrorIs(t, err, storage.ErrNotFound)
				}
				degree, err := graph.GetOutDegree(inner, "a")
				require.NoError(t, err)
				require.Equal(t, 1, degree)
				admission := mutationNodeReadAdmission{pattern: nodePatternInfo{variable: "n"}, predicate: compileRowPredicateProgram(inner, "n.secret IS NOT NULL")}
				accepted, err := admission.holds(inner, read, visible, nil)
				require.NoError(t, err)
				require.False(t, accepted, "a predicate cannot recover a denied property")
				require.Nil(t, storage.MutationReadScopeOf(inner))
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Same(t, originalScope, storage.MutationReadScopeOf(restricted))
	require.Same(t, originalHandout, storage.MutationReadOf(pinned, nil))
	require.True(t, original.tx.MutationReadsTracked())
	_, err = original.CreateNode(ctx, &storage.Node{ID: "own", Labels: []string{"Written"}})
	require.NoError(t, err)
	require.NoError(t, end(restricted))
	_, err = writer.Execute(restricted, "COMMIT", nil)
	require.ErrorIs(t, err, storage.ErrConflict, "comparison must not discharge the original direct native guard")
	_, err = store.GetNode(ctx, "own")
	require.ErrorIs(t, err, storage.ErrNotFound)
}
