package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// N152-872: after another client commits the same relationships, a transaction
// that locks them without changing them reads each locked relationship's
// committed image once, not every locked relationship at every later read.
// This drives the public transaction and metrics paths: the peer commits the
// relationships after the transaction snapshot, the transaction takes only
// their write locks (no staged change), then repeats adjacency, unrelated
// adjacency and between reads.
func TestWriteOwnedReadImagesReadLockedRelationshipOnce(t *testing.T) {
	ctx := t.Context()
	be, reg, _, _ := setupAttachedEngine(t)

	const (
		relationshipCount = 48
		adjacencyReads    = 5
		betweenReads      = 8
	)
	doc := NodeID("test:doc")
	other := NodeID("test:other")
	bystander := NodeID("test:bystander")
	for _, node := range []*Node{
		{ID: doc, Labels: []string{"Doc"}, Properties: map[string]interface{}{"id": "doc"}},
		{ID: other, Labels: []string{"Doc"}, Properties: map[string]interface{}{"id": "other"}},
		{ID: bystander, Labels: []string{"Doc"}, Properties: map[string]interface{}{"id": "bystander"}},
	} {
		_, err := be.CreateNode(ctx, node)
		require.NoError(t, err, node.ID)
	}
	edgeIDs := make([]EdgeID, 0, relationshipCount)
	partIDs := make([]NodeID, 0, relationshipCount)
	for i := 0; i < relationshipCount; i++ {
		part := NodeID(fmt.Sprintf("test:part-%03d", i))
		_, err := be.CreateNode(ctx, &Node{ID: part, Labels: []string{"Part"}, Properties: map[string]interface{}{"id": string(part)}})
		require.NoError(t, err, part)
		id := EdgeID(fmt.Sprintf("test:link-%03d", i))
		require.NoError(t, be.CreateEdge(ctx, &Edge{
			ID:         id,
			StartNode:  doc,
			EndNode:    part,
			Type:       "LINK",
			Properties: map[string]interface{}{"value": int64(1)},
		}), id)
		edgeIDs = append(edgeIDs, id)
		partIDs = append(partIDs, part)
	}
	unrelated := EdgeID("test:unrelated")
	require.NoError(t, be.CreateEdge(ctx, &Edge{
		ID:         unrelated,
		StartNode:  other,
		EndNode:    bystander,
		Type:       "LINK",
		Properties: map[string]interface{}{"value": int64(1)},
	}))

	tx, err := be.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	// Warm the pinned snapshot's adjacency and edge reads before the peer
	// commits, as an application transaction that already read would.
	edges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: doc})
	require.NoError(t, err)
	require.Len(t, edges, relationshipCount)
	otherEdges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: other})
	require.NoError(t, err)
	require.Len(t, otherEdges, 1)

	// Another client commits the same relationships after this transaction's
	// snapshot, and an unrelated relationship it does not lock.
	peer, err := be.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, peer.SetNamespace("test"))
	for _, id := range edgeIDs {
		edge, err := peer.GetEdge(ctx, id)
		require.NoError(t, err, id)
		edge.Properties["value"] = int64(2)
		require.NoError(t, peer.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}), id)
	}
	peerUnrelated, err := peer.GetEdge(ctx, unrelated)
	require.NoError(t, err)
	peerUnrelated.Properties["value"] = int64(9)
	require.NoError(t, peer.UpdateEdge(ctx, EdgeUpdateRequest{After: peerUnrelated}))
	require.NoError(t, peer.Commit())

	// The transaction locks each relationship without staging a change, as a
	// no-op SET r += {} does.
	for _, id := range edgeIDs {
		latest, err := tx.LockEdgeForWrite(ctx, id)
		require.NoError(t, err, id)
		require.NotNil(t, latest, "%s: the peer commit is after the snapshot", id)
		require.Equal(t, int64(2), latest.Properties["value"], id)
	}
	require.False(t, tx.HasPendingEdgeMutations(), "the transaction staged no relationship write")

	t.Run("repeated adjacency reads", func(t *testing.T) {
		before := findOpDurationSampleCount(t, reg, "get")
		for read := 0; read < adjacencyReads; read++ {
			edges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: doc})
			require.NoError(t, err)
			require.Len(t, edges, relationshipCount)
			for _, edge := range edges {
				require.Equal(t, int64(2), edge.Properties["value"], "read %d of %s", read, edge.ID)
			}
		}
		after := findOpDurationSampleCount(t, reg, "get")
		require.Zero(t, after-before, "repeated adjacency reads loaded locked relationships from the store again")
	})

	t.Run("unrelated node adjacency read", func(t *testing.T) {
		before := findOpDurationSampleCount(t, reg, "get")
		edges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: other})
		require.NoError(t, err)
		require.Len(t, edges, 1)
		require.Equal(t, int64(1), edges[0].Properties["value"], "an unlocked peer commit stays outside the pinned snapshot")
		after := findOpDurationSampleCount(t, reg, "get")
		require.Zero(t, after-before, "an unrelated node's adjacency read loaded locked relationships")
	})

	t.Run("between reads of locked pairs", func(t *testing.T) {
		before := findOpDurationSampleCount(t, reg, "get")
		for i := 0; i < betweenReads; i++ {
			edge, err := tx.GetEdgeBetween(ctx, doc, partIDs[i], "LINK")
			require.NoError(t, err)
			require.NotNil(t, edge, "pair %d", i)
			require.Equal(t, int64(2), edge.Properties["value"])
		}
		after := findOpDurationSampleCount(t, reg, "get")
		require.Zero(t, after-before, "between reads loaded locked relationships from the store again")
	})

	t.Run("read-your-writes and commit after the lock refresh", func(t *testing.T) {
		updated, err := tx.GetEdge(ctx, edgeIDs[0])
		require.NoError(t, err)
		require.Equal(t, int64(2), updated.Properties["value"])
		updated.Properties["value"] = int64(99)
		require.NoError(t, tx.UpdateEdge(ctx, EdgeUpdateRequest{After: updated}))
		require.NoError(t, tx.DeleteEdge(ctx, edgeIDs[1]))

		edges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: doc})
		require.NoError(t, err)
		require.Len(t, edges, relationshipCount-1)
		values := make(map[EdgeID]interface{}, len(edges))
		for _, edge := range edges {
			values[edge.ID] = edge.Properties["value"]
		}
		require.Equal(t, int64(99), values[edgeIDs[0]], "a staged write shadows the locked read image")
		_, deletedPresent := values[edgeIDs[1]]
		require.False(t, deletedPresent, "a staged delete hides the locked read image")
		for _, id := range edgeIDs[2:] {
			require.Equal(t, int64(2), values[id], "unstaged locked relationship %s", id)
		}

		snapshotUnrelated, err := tx.GetEdge(ctx, unrelated)
		require.NoError(t, err)
		require.Equal(t, int64(1), snapshotUnrelated.Properties["value"], "an unlocked peer commit stays outside the pinned snapshot")

		require.NoError(t, tx.Commit(), "a write on a lock-refreshed relationship must not conflict with the peer it waited for")
		stored, err := be.GetEdge(ctx, edgeIDs[0])
		require.NoError(t, err)
		require.Equal(t, int64(99), stored.Properties["value"])
		_, err = be.GetEdge(ctx, edgeIDs[1])
		require.ErrorIs(t, err, ErrNotFound)
		storedUnrelated, err := be.GetEdge(ctx, unrelated)
		require.NoError(t, err)
		require.Equal(t, int64(9), storedUnrelated.Properties["value"], "the peer's unrelated commit remains")
	})
}
