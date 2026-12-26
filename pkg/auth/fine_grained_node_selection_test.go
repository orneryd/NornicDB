package auth

import (
	"context"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A selected read shows a limited principal the nodes and properties the batch
// read shows it, and reports no node it may not see, also when only the
// presence is asked.
func TestFineGrainedNodeSelectionAnswersAsTheBatchRead(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "work")
	ids := []storage.NodeID{"open", "archived", "note", "secret", "absent"}
	for id, node := range map[storage.NodeID]*storage.Node{
		"open":     {Labels: []string{"Article"}, Properties: map[string]any{"title": "a", "draft": true, "level": "public"}},
		"archived": {Labels: []string{"Article", "Archived"}, Properties: map[string]any{"title": "b", "level": "public"}},
		"note":     {Labels: []string{"Note"}, Properties: map[string]any{"title": "c", "level": "public"}},
		"secret":   {Labels: []string{"Article"}, Properties: map[string]any{"title": "d", "level": "secret"}},
	} {
		node.ID, node.ChunkEmbeddings = id, [][]float32{{1, 2}}
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	article := FineGrainedScope{Kind: FineGrainedNode, Types: []string{"Article"}}
	byLevel := article
	byLevel.Predicate = &FineGrainedPredicate{Property: "level", Operator: "=", Value: "public"}
	for name, visible := range map[string]struct {
		scope FineGrainedScope
		ids   []storage.NodeID
	}{
		"label":    {article, []storage.NodeID{"open", "secret"}},
		"property": {byLevel, []storage.NodeID{"open"}},
	} {
		t.Run(name, func(t *testing.T) {
			policy, err := CompileFineGrainedPolicy(GraphFineGrainedActions(), FineGrainedCatalog{
				Definitions: []FineGrainedEntitlement{
					{ID: "see", Action: "graph.node.traverse", Scope: visible.scope},
					{ID: "hide", Action: "graph.node.traverse", Deny: true, Scope: FineGrainedScope{Kind: FineGrainedNode, Types: []string{"Archived"}}},
					{ID: "title", Action: "graph.node.property.read", Scope: FineGrainedScope{Kind: FineGrainedNode, Properties: []string{"title"}}},
				},
				Assignments: map[string][]string{"reader": {"see", "hide", "title"}},
			})
			require.NoError(t, err)
			request := &FineGrainedRequest{Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(string) string { return "work-id" }}
			graph := request.Graph(engine, "work")
			batch, err := graph.BatchGetNodes(t.Context(), ids)
			require.NoError(t, err)
			require.Len(t, batch, len(visible.ids))
			bodies, err := graph.(storage.BatchNodeWithoutEmbeddingsReader).BatchGetNodesWithoutEmbeddings(t.Context(), ids)
			require.NoError(t, err)
			require.Len(t, bodies, len(batch))
			for id, node := range bodies {
				require.Equal(t, batch[id].Properties, node.Properties)
				require.Equal(t, batch[id].Labels, node.Labels)
				require.False(t, node.HasChunkEmbeddings(), "the principal may not read vectors, nor that there are some")
			}

			present := map[storage.NodeID]bool{}
			require.NoError(t, storage.ReadNodeSelectionThrough(t.Context(), graph, storage.NodeSelection{IDs: ids, Presence: true}, func(position int, node *storage.Node) error {
				require.Nil(t, node)
				present[ids[position]] = true
				return nil
			}))
			nodes := map[storage.NodeID]*storage.Node{}
			require.NoError(t, storage.ReadNodeSelectionThrough(t.Context(), graph, storage.NodeSelection{IDs: ids, Properties: []string{"title", "draft"}}, func(position int, node *storage.Node) error {
				nodes[ids[position]] = node
				return nil
			}))
			for _, selection := range []storage.NodeSelection{{IDs: ids, Presence: true}, {IDs: ids, Properties: []string{"title"}}} {
				canceled, cancel := context.WithCancel(t.Context())
				require.ErrorIs(t, storage.ReadNodeSelectionThrough(canceled, graph, selection, func(int, *storage.Node) error { cancel(); return nil }), context.Canceled)
			}
			require.Len(t, present, len(visible.ids))
			require.Len(t, nodes, len(visible.ids))
			for _, id := range visible.ids {
				require.True(t, present[id])
				require.Equal(t, batch[id].Properties, nodes[id].Properties, "draft is not readable, so it is not returned")
				require.Equal(t, batch[id].Labels, nodes[id].Labels)
			}
		})
	}
}
