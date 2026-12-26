package storage

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPublishedEntityChangesReadsThroughTheCapturedCut(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	other := NewNamespacedEngine(engine, "other")
	ctx := t.Context()
	changes, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	require.NotNil(t, changes)
	from := changes.Cut()
	_, err = other.CreateNode(ctx, &Node{ID: "neighbour"})
	require.NoError(t, err)
	_, err = ns.CreateNode(ctx, &Node{ID: "a", Properties: map[string]any{"value": "captured"}})
	require.NoError(t, err)
	_, err = ns.CreateNode(ctx, &Node{ID: "b"})
	require.NoError(t, err)
	require.NoError(t, ns.CreateEdge(ctx, &Edge{ID: "edge", StartNode: "a", EndNode: "b", Type: "LINK"}))
	snapshot, err := OpenPublishedEntitySnapshot(ctx, ns, false)
	require.NoError(t, err)
	defer snapshot.Close()
	cut := snapshot.PublishedCut()
	nodes, edges, complete := changes.Between(from, cut)
	require.True(t, complete)
	require.ElementsMatch(t, []NodeID{"a", "b"}, nodes)
	require.Empty(t, edges)
	node, err := ns.GetNode(ctx, "a")
	require.NoError(t, err)
	node.Properties["value"] = "after"
	require.NoError(t, ns.UpdateNode(ctx, NodeUpdateRequest{After: node}))
	captured, err := snapshot.GetQueryNode(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, "captured", captured.Properties["value"])
	changes.Advance(cut)
	nodes, edges, complete = changes.Between(cut, changes.Cut())
	require.True(t, complete)
	require.Equal(t, []NodeID{"a"}, nodes)
	require.Empty(t, edges)
}

func TestPublishedEntityChangesOverflowRequiresNewBaseline(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	changes, err := NewPublishedEntityChanges(ns, true)
	require.NoError(t, err)
	require.NotNil(t, changes)
	from := changes.Cut()
	later := PublishedEntityCut{oracle: from.oracle, version: from.version + 2}
	changes.log.record(AffectedFact{EdgeID: EdgeID("docs:" + strings.Repeat("x", publishedEntityChangeBytes))}, later.version)
	_, _, complete := changes.Between(from, later)
	require.False(t, complete)

	after := PublishedEntityCut{oracle: from.oracle, version: later.version + 1}
	changes.log.record(AffectedFact{EdgeID: "docs:edge"}, after.version)
	nodes, edges, complete := changes.Between(later, after)
	require.True(t, complete)
	require.Empty(t, nodes)
	require.Equal(t, []EdgeID{"edge"}, edges)
}

func TestPublishedEntityChangesSharesHistoryAcrossProjections(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	fast, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	slow, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	require.Same(t, fast.log, slow.log)
	from := fast.Cut()
	_, err = ns.CreateNode(t.Context(), &Node{ID: "first"})
	require.NoError(t, err)
	first := fast.Cut()
	fast.Advance(first)
	_, err = ns.CreateNode(t.Context(), &Node{ID: "second"})
	require.NoError(t, err)
	second := fast.Cut()
	nodes, _, complete := slow.Between(from, second)
	require.True(t, complete)
	require.ElementsMatch(t, []NodeID{"first", "second"}, nodes)
	nodes, _, complete = fast.Between(first, second)
	require.True(t, complete)
	require.Equal(t, []NodeID{"second"}, nodes)
	slow.Advance(second)
	fast.Advance(second)
	require.Empty(t, fast.log.changed)
}
