package storage

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// The edge is hidden at both published cuts. Force a new publication
// between the endpoint reads to verify they stay on one comparison cut.
func TestMutationEdgePopulationUsesOneCurrentCut(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	const first, second NodeID = "test:first", "test:second"
	_, err := engine.CreateNode(ctx, &Node{ID: first, Labels: []string{"Visible"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &Node{ID: second, Labels: []string{"Hidden"}})
	require.NoError(t, err)

	begin := func() *BadgerTransaction {
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		require.NoError(t, tx.SetNamespace("test"))
		t.Cleanup(func() { _ = tx.Rollback() })
		return tx
	}
	waiter := begin()
	waiter.mixedReadCut.Store(true)
	finish := waiter.BeginMutationReads(nil)
	defer func() { require.NoError(t, finish(ctx)) }()

	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:edge", StartNode: first, EndNode: second, Type: "R"}))
	writer := begin()
	for id, label := range map[NodeID]string{first: "Hidden", second: "Visible"} {
		node, err := writer.GetNode(ctx, id)
		require.NoError(t, err)
		node.Labels = []string{label}
		require.NoError(t, writer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	}

	visible := func(node *Node) bool { return !slices.Contains(node.Labels, "Hidden") }
	inspected := false
	err = waiter.ValidateMutationEdgePopulation(ctx, nil, []string{"R"}, []string{}, visible, func(edge *Edge, readNode func(NodeID) (*Node, error)) (bool, error) {
		start, err := readNode(edge.StartNode)
		require.NoError(t, err)
		require.True(t, visible(start))
		require.NoError(t, writer.Commit())
		end, err := readNode(edge.EndNode)
		require.NoError(t, err)
		require.False(t, visible(end), "the endpoint is read from the same cut as the start")
		inspected = true
		return visible(start) && visible(end), nil
	})
	require.NoError(t, err)
	require.True(t, inspected)
	current, err := engine.GetNode(ctx, second)
	require.NoError(t, err)
	require.True(t, visible(current), "the peer did publish during the check")
}
