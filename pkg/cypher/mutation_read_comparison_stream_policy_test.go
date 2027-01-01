package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationReadComparisonIDsOnlyStreamKeepsPolicyImages(t *testing.T) {
	for _, route := range []struct {
		name, label string
		queryNodes  bool
	}{
		{"general", "", false},
		{"labeled_query_nodes", "Visible", true},
	} {
		t.Run(route.name, func(t *testing.T) {
			ctx := t.Context()
			base := newTestMemoryEngine(t)
			store := storage.NewNamespacedEngine(base, "tenant")
			for _, node := range []*storage.Node{
				{ID: "a", Labels: []string{"Visible"}, Properties: map[string]any{"tenant": "blue", "score": int64(0), "secret": "private"}},
				{ID: "hidden", Labels: []string{"Visible"}, Properties: map[string]any{"tenant": "red", "score": int64(9), "secret": "private"}},
			} {
				_, err := store.CreateNode(ctx, node)
				require.NoError(t, err)
			}
			_, err := storage.NewNamespacedEngine(base, "other").CreateNode(ctx, &storage.Node{ID: "foreign", Labels: []string{"Visible"}, Properties: map[string]any{"tenant": "blue", "score": int64(99)}})
			require.NoError(t, err)
			restricted := rightsContext(t, ctx,
				auth.FineGrainedEntitlement{ID: "red-hidden", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Predicate: &auth.FineGrainedPredicate{Property: "tenant", Operator: "=", Value: "red"}}},
				auth.FineGrainedEntitlement{ID: "secret-hidden", Action: "graph.node.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"secret"}}},
			)
			writer := NewStorageExecutor(store)
			_, err = writer.Execute(restricted, "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
			original, native := nativeTransactionView(writer.getStorage(restricted))
			require.True(t, native)
			scope := &storage.MutationReadScope{Names: &storage.MutationReadNames{Properties: []string{"score"}}}
			restricted = storage.WithMutationReadScope(restricted, scope)
			end := original.BeginMutationReads(nil)
			pinned, err := original.GetNode(restricted, "a")
			require.NoError(t, err)
			require.Equal(t, int64(0), pinned.Properties["score"])
			handout := storage.MutationReadOf(pinned, nil)
			require.NotNil(t, handout)
			phase, err := original.tx.CaptureMutationReadPhase(restricted, nil, nil, nil, nil)
			require.NoError(t, err)
			defer phase.Close()
			peer := NewStorageExecutor(store)
			_, err = peer.Execute(ctx, "MATCH(n:Visible) WHERE n.tenant='blue' SET n.score=5", nil)
			require.NoError(t, err)
			_, err = store.CreateNode(ctx, &storage.Node{ID: "fresh", Labels: []string{"Visible"}, Properties: map[string]any{"tenant": "blue", "score": int64(6), "secret": "private"}})
			require.NoError(t, err)
			err = original.tx.WithMutationReadComparison(restricted, nil, nil, func(comparison *storage.MutationReadComparison) error {
				// These writes happen after the comparison's committed cut.
				_, err := peer.Execute(ctx, "MATCH(n:Visible) WHERE n.tenant='blue' SET n.score=8", nil)
				require.NoError(t, err)
				_, err = store.CreateNode(ctx, &storage.Node{ID: "later", Labels: []string{"Visible"}, Properties: map[string]any{"tenant": "blue", "score": int64(7)}})
				require.NoError(t, err)
				return writer.withMutationReadComparisonPhase(restricted, comparison, phase, func(inner context.Context, read *StorageExecutor) error {
					graph := read.getStorage(inner)
					got := make(map[storage.NodeID]int64)
					filtered := 0
					err := graph.StreamNodesWithOptions(inner, storage.StreamNodesOptions{
						Label: route.label, QueryNodes: route.queryNodes, IDsOnly: true, StripEmbeddings: true,
						Projection: []string{"score", "secret"},
						PropertyFilter: func(properties map[string]any) bool {
							filtered++
							require.Equal(t, "blue", properties["tenant"], "policy requires a field outside the requested output projection")
							require.NotContains(t, properties, "secret", "caller filter sees only the authorized image")
							return true
						},
					}, func(node *storage.Node) error {
						require.Equal(t, []string{"Visible"}, node.Labels)
						require.Len(t, node.Properties, 1)
						require.NotContains(t, node.Properties, "secret")
						require.NotContains(t, node.Properties, "tenant")
						_, duplicate := got[node.ID]
						require.False(t, duplicate)
						score, ok := node.Properties["score"].(int64)
						require.True(t, ok)
						got[node.ID] = score
						return nil
					})
					require.NoError(t, err)
					require.Equal(t, map[storage.NodeID]int64{"a": 5, "fresh": 6}, got)
					require.Equal(t, 2, filtered)
					require.Nil(t, storage.MutationReadScopeOf(inner))
					require.Nil(t, read.txContext)
					return nil
				})
			})
			require.NoError(t, err)
			require.Same(t, scope, storage.MutationReadScopeOf(restricted))
			require.Same(t, handout, storage.MutationReadOf(pinned, nil))
			require.True(t, original.tx.MutationReadsTracked())
			unchanged, err := original.GetNode(restricted, "a")
			require.NoError(t, err)
			require.Equal(t, int64(0), unchanged.Properties["score"])
			_, err = original.CreateNode(ctx, &storage.Node{ID: "must-not-publish", Labels: []string{"Visible"}})
			require.NoError(t, err)
			require.NoError(t, end(restricted))
			_, err = writer.Execute(restricted, "COMMIT", nil)
			require.ErrorIs(t, err, storage.ErrConflict, "comparison does not waive the original direct native guard")
			_, err = store.GetNode(ctx, "must-not-publish")
			require.ErrorIs(t, err, storage.ErrNotFound)
		})
	}
}
