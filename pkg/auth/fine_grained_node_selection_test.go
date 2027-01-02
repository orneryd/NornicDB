package auth

import (
	"context"
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A selected read shows a limited principal the nodes and properties the batch
// read shows it, and reports no node it may not see, also when only the
// presence is asked.
func TestFineGrainedNodeSelectionAnswersAsTheBatchRead(t *testing.T) {
	// The cache holds fewer nodes than are asked for: kept bodies would answer before an index.
	base, err := fixtureowner.TrackResult[*storage.MemoryEngine](t, storage.ErrStorageClosed)(storage.NewMemoryEngineWithOptions(storage.BadgerOptions{NodeCacheMaxEntries: 100}))
	require.NoError(t, err)
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, base), "work")
	require.NoError(t, engine.GetSchema().AddPropertyIndex("article_title", "Article", []string{"title"}))
	ids := []storage.NodeID{"open", "archived", "note", "secret", "absent"}
	// Enough hidden nodes for a read to take titles from the index, which has no labels.
	for index := range 2000 {
		id := storage.NodeID(fmt.Sprint("hidden", index))
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Article", "Archived"}, Properties: map[string]any{"title": "h", "level": "public"}})
		require.NoError(t, err)
		ids = append(ids, id)
	}
	for id, node := range map[storage.NodeID]*storage.Node{
		"open":     {Labels: []string{"Article"}, Properties: map[string]any{"title": "a", "draft": true, "level": "public"}},
		"archived": {Labels: []string{"Article", "Archived"}, Properties: map[string]any{"title": "b", "level": "public"}},
		"note":     {Labels: []string{"Note"}, Properties: map[string]any{"title": "c", "level": "public"}},
		"secret":   {Labels: []string{"Article"}, Properties: map[string]any{"title": "d", "level": "secret"}},
	} {
		node.ID = id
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
			walks := 0
			walking := storage.WithReadMemory(t.Context(), func(bytes int64) error {
				if bytes > 0 {
					walks++
				}
				return nil
			})
			titles := storage.NodeSelection{IDs: ids, Properties: []string{"title"}, ValuesOnly: true}
			require.NoError(t, storage.ReadNodeSelectionThrough(walking, engine, titles, func(int, *storage.Node) error { return nil }))
			require.Equal(t, 1, walks, "without rights the index answers")
			values := map[storage.NodeID]any{}
			require.NoError(t, storage.ReadNodeSelectionThrough(walking, graph, titles, func(position int, node *storage.Node) error {
				values[ids[position]] = node.Properties["title"]
				return nil
			}))
			require.Equal(t, 1, walks, "with rights it does not")
			require.Len(t, values, len(visible.ids), "the rights look at the labels also when the caller does not")
			for _, selection := range []storage.NodeSelection{{IDs: ids, Presence: true}, {IDs: ids, Properties: []string{"title"}}} {
				canceled, cancel := context.WithCancel(t.Context())
				require.ErrorIs(t, storage.ReadNodeSelectionThrough(canceled, graph, selection, func(int, *storage.Node) error { cancel(); return nil }), context.Canceled)
			}
			require.Len(t, present, len(visible.ids))
			require.Len(t, nodes, len(visible.ids))
			for _, id := range visible.ids {
				require.True(t, present[id])
				require.Equal(t, batch[id].Properties["title"], values[id])
				require.Equal(t, batch[id].Properties, nodes[id].Properties, "draft is not readable, so it is not returned")
				require.Equal(t, batch[id].Labels, nodes[id].Labels)
			}
		})
	}
}
