package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Read origin belongs to the delivered image, never the entity ID or a later
// transaction lock. Projection and copying preserve it; persisted/cache owners
// clear it so a new snapshot cannot inherit another read's authority.
func TestNativeReadOriginStaysWithTheDeliveredImage(t *testing.T) {
	engine := newLockedAdjacencyEngine(t, true)
	ctx := t.Context()
	tx := beginPinnedAdjacencyReader(t, engine, 1)
	snapshot, err := tx.GetNode(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	require.False(t, snapshot.IsCurrentReadOrigin())
	oldCopy := copyNode(snapshot)
	after := copyNode(snapshot)
	after.Properties["peer"] = true
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: snapshot, After: after}))
	current, err := tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	require.True(t, current.IsCurrentReadOrigin())
	require.True(t, current.IsWriteOwnedReadOrigin())
	require.False(t, snapshot.IsCurrentReadOrigin())
	require.False(t, oldCopy.IsCurrentReadOrigin())
	projected, err := tx.GetNodeProjected(ctx, lockedAdjacencyNode, []string{"id"})
	require.NoError(t, err)
	require.True(t, projected.IsCurrentReadOrigin())
	require.True(t, copyNode(current).IsCurrentReadOrigin())
	adjacency, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: lockedAdjacencyNode})
	require.NoError(t, err)
	require.Len(t, adjacency, 1)
	require.True(t, adjacency[0].IsCurrentReadOrigin())
	edge, err := tx.GetEdge(ctx, lockedAdjacencyEdge)
	require.NoError(t, err)
	require.True(t, edge.IsCurrentReadOrigin())
	require.False(t, edge.IsWriteOwnedReadOrigin(), "a locked endpoint does not own the relationship body")
	require.True(t, copyEdge(edge).IsCurrentReadOrigin())
	current.markStored()
	require.True(t, current.IsWriteOwnedReadOrigin(), "encoding the caller image does not revoke its query proof")
	fresh, err := engine.GetNode(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	require.False(t, fresh.IsCurrentReadOrigin())
}

func TestNativeReadOriginPreservesPublicMetadataAndIndependentInterning(t *testing.T) {
	metadata := NodeRuntimeMetadata{Database: "scope"}
	first, second := &Node{}, &Node{}
	first.SetRuntimeMetadata(metadata)
	second.SetRuntimeMetadata(metadata)
	require.Same(t, first.runtime, second.runtime)
	markCurrentReadNode(first)
	require.True(t, first.IsCurrentReadOrigin())
	require.False(t, second.IsCurrentReadOrigin())
	require.Equal(t, metadata, first.RuntimeMetadata())
	require.NotSame(t, first.runtime, second.runtime)
	first.setCurrentReadOrigin(false)
	require.Same(t, first.runtime, second.runtime)
	var nilNode *Node
	var nilEdge *Edge
	require.False(t, nilNode.IsCurrentReadOrigin())
	require.False(t, nilEdge.IsCurrentReadOrigin())
	require.Nil(t, markCurrentReadNode(nilNode))
	require.Nil(t, markCurrentReadEdge(nilEdge))
}

// Following a locked anchor supplies the other endpoint's current read view,
// not ownership of that endpoint. A later lock on its ID cannot promote a
// previously delivered value or a detached copy of that value.
func TestNativeReadOriginDoesNotProtectAnAdjacentSourceRetroactively(t *testing.T) {
	engine := newLockedAdjacencyEngine(t, true)
	ctx := t.Context()
	tx := beginPinnedAdjacencyReader(t, engine, 1)
	_, err := tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	edges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: lockedAdjacencyNode})
	require.NoError(t, err)
	require.Len(t, edges, 1)
	old, err := tx.GetNode(ctx, lockedAdjacencyOther)
	require.NoError(t, err)
	require.True(t, old.IsCurrentReadOrigin())
	require.False(t, old.IsWriteOwnedReadOrigin())
	detached := copyNode(old)
	after := copyNode(old)
	after.Properties["peer"] = true
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: old, After: after}))
	current, err := tx.LockNodeForWrite(ctx, lockedAdjacencyOther)
	require.NoError(t, err)
	require.True(t, current.IsWriteOwnedReadOrigin())
	require.Equal(t, true, current.Properties["peer"])
	require.False(t, old.IsWriteOwnedReadOrigin())
	require.False(t, detached.IsWriteOwnedReadOrigin())
	require.Nil(t, old.Properties["peer"])
	fresh, err := tx.GetNodeProjected(ctx, lockedAdjacencyOther, []string{"peer"})
	require.NoError(t, err)
	require.True(t, fresh.IsWriteOwnedReadOrigin())
	require.Equal(t, true, fresh.Properties["peer"])
}
