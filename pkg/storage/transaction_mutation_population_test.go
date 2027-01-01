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

func TestMutationRelationshipEndpointUsesCandidateCut(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := engine.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	base := &Edge{ID: "test:base", Type: "FACT", StartNode: "test:a", EndNode: "test:b", Properties: map[string]any{"visible": true}}
	require.NoError(t, engine.CreateEdge(ctx, base))
	waiter, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, waiter.SetNamespace("test"))
	t.Cleanup(func() { _ = waiter.Rollback() })
	waiter.mixedReadCut.Store(true)
	finish := waiter.BeginMutationReads(nil)
	defer func() { require.NoError(t, finish(ctx)) }()

	link := &Edge{ID: "test:link", Type: "NEXT", StartNode: NodeID("test:") + EdgeEndpointID("base"), EndNode: "test:b"}
	require.NoError(t, engine.CreateEdge(ctx, link))
	inspected := false
	err = waiter.ValidateMutationEdgePopulationAt(ctx, nil, []string{"NEXT"}, nil, func(*Node) bool { return true }, func(edge *Edge, read MutationEndpointReader) (bool, error) {
		id, ok := physicalEndpointEdge(edge.StartNode)
		require.True(t, ok)
		require.Equal(t, base.ID, id)
		// Publish a change after selecting the link but before checking its endpoint.
		after := *base
		after.Properties = map[string]any{"visible": false}
		require.NoError(t, engine.UpdateEdge(ctx, EdgeUpdateRequest{Before: base, After: &after}))
		target, err := read.Edge(id)
		require.NoError(t, err)
		require.Equal(t, true, target.Properties["visible"])
		inspected = true
		return true, nil
	})
	require.True(t, inspected)
	require.ErrorIs(t, err, ErrConflict)
	current, err := engine.GetEdge(ctx, base.ID)
	require.NoError(t, err)
	require.Equal(t, false, current.Properties["visible"])
}
