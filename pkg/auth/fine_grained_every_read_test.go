package auth

import (
	"context"
	"reflect"
	"slices"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Every read that access control passes on hands out what the user may see of one image of
// the node: no hidden node, no hidden property, no metadata of an embedding that holds hidden
// text. A new read of nodes has to be added here.
func TestFineGrainedEveryReadIsChecked(t *testing.T) {
	ctx := t.Context()
	raw, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })
	engine := storage.NewNamespacedEngine(raw, "work")
	for id, node := range map[storage.NodeID]*storage.Node{
		"first":  {Labels: []string{"Doc"}, Properties: map[string]any{"title": "first", "key": "k", "secret": "s"}},
		"second": {Labels: []string{"Doc"}, Properties: map[string]any{"title": "second", "key": "k", "secret": "s"}},
		"hidden": {Labels: []string{"Doc", "Secret"}, Properties: map[string]any{"title": "hidden", "key": "h"}},
	} {
		node.ID, node.EmbedMeta = id, map[string]any{"chunk_count": 40, "chunk_texts": []string{"secret text"}}
		for piece := range 40 { // stored apart from the node
			vector := make([]float32, 512)
			vector[piece] = 1
			node.ChunkEmbeddings = append(node.ChunkEmbeddings, vector)
		}
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	policy, err := CompileFineGrainedPolicy(GraphFineGrainedActions(), FineGrainedCatalog{
		Definitions: []FineGrainedEntitlement{
			{ID: "see", Action: "graph.node.traverse", Scope: FineGrainedScope{Kind: FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "hide", Action: "graph.node.traverse", Deny: true, Scope: FineGrainedScope{Kind: FineGrainedNode, Types: []string{"Secret"}}},
			{ID: "vectors", Action: "graph.node.embedding.read", Scope: FineGrainedScope{Kind: FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "title", Action: "graph.node.property.read", Scope: FineGrainedScope{Kind: FineGrainedNode, Properties: []string{"title"}}},
		},
		Assignments: map[string][]string{"reader": {"see", "hide", "vectors", "title"}},
	})
	require.NoError(t, err)
	request := &FineGrainedRequest{Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(string) string { return "id" }}
	graph := request.Graph(engine, "work").(*fineGrainedGraph)

	ids := []storage.NodeID{"first", "second", "hidden"}
	one := func(read func(context.Context, storage.NodeID) (*storage.Node, error)) func() ([]*storage.Node, error) {
		return func() (nodes []*storage.Node, err error) {
			for _, id := range ids {
				node, err := read(ctx, id)
				if id == "hidden" {
					require.ErrorIs(t, err, storage.ErrNotFound)
				} else if err != nil {
					return nil, err
				}
				nodes = append(nodes, node)
			}
			return nodes[:2], nil
		}
	}
	many := func(read func(context.Context, []storage.NodeID) (map[storage.NodeID]*storage.Node, error)) func() ([]*storage.Node, error) {
		return func() (nodes []*storage.Node, err error) {
			byID, err := read(ctx, ids)
			for _, node := range byID {
				nodes = append(nodes, node)
			}
			return nodes, err
		}
	}
	walk := func(read func(visit func(*storage.Node) error) error) func() ([]*storage.Node, error) {
		return func() (nodes []*storage.Node, err error) {
			err = read(func(node *storage.Node) error { nodes = append(nodes, node); return nil })
			return nodes, err
		}
	}
	properties := []string{"title", "key", "secret"}
	reads := map[string]func() ([]*storage.Node, error){
		"GetNode":                        one(graph.GetNode),
		"GetNodeWithoutEmbeddings":       one(graph.GetNodeWithoutEmbeddings),
		"BatchGetNodes":                  many(graph.BatchGetNodes),
		"BatchGetNodesWithoutEmbeddings": many(graph.BatchGetNodesWithoutEmbeddings),
		"GetNodesByLabel":                func() ([]*storage.Node, error) { return graph.GetNodesByLabel(ctx, "Doc") },
		"AllNodes":                       func() ([]*storage.Node, error) { return graph.AllNodes(ctx) },
		"GetFirstNodeByLabel": func() ([]*storage.Node, error) {
			node, err := graph.GetFirstNodeByLabel(ctx, "Doc")
			return []*storage.Node{node, node}, err
		},
		"ReadNodeSelection": walk(func(visit func(*storage.Node) error) error {
			return graph.ReadNodeSelection(ctx, storage.NodeSelection{IDs: ids, Properties: properties}, func(_ int, node *storage.Node) error { return visit(node) })
		}),
		"StreamNodesByLabelProjected": walk(func(visit func(*storage.Node) error) error {
			return graph.StreamNodesByLabelProjected(ctx, "Doc", properties, visit)
		}),
		"StreamNodesWithOptions": walk(func(visit func(*storage.Node) error) error {
			return graph.StreamNodesWithOptions(ctx, storage.StreamNodesOptions{QueryNodes: true, StripEmbeddings: true}, visit)
		}),
	}
	node := reflect.TypeFor[*storage.Node]()
	carries := func(kind reflect.Type) bool {
		return kind == node || (kind.Kind() == reflect.Slice || kind.Kind() == reflect.Map) && kind.Elem() == node
	}
	for method := range reflect.TypeOf(graph).Methods() {
		gives := slices.ContainsFunc(slices.Collect(method.Type.Outs()), carries)
		for in := range method.Type.Ins() {
			gives = gives || in.Kind() == reflect.Func && slices.ContainsFunc(slices.Collect(in.Ins()), carries)
		}
		if gives {
			require.Contains(t, reads, method.Name, "a read of nodes that this test does not know")
		}
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			nodes, err := read()
			require.NoError(t, err)
			require.Len(t, nodes, 2)
			for _, node := range nodes {
				require.Contains(t, []storage.NodeID{"first", "second"}, node.ID)
				require.Equal(t, map[string]any{"title": string(node.ID)}, node.Properties)
				require.Empty(t, node.EmbedMeta)
				require.Empty(t, node.ChunkEmbeddings)
			}
		})
	}
	for _, id := range ids {
		meta, err := graph.GetNodeEmbeddingMeta(ctx, id)
		require.Empty(t, meta)
		if id == "hidden" {
			require.ErrorIs(t, err, storage.ErrNotFound)
		} else {
			require.NoError(t, err)
		}
	}
}
