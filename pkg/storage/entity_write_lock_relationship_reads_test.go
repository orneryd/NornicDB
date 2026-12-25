package storage

import (
	"context"
	"sort"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"testing"

	"github.com/stretchr/testify/require"
)

// NOR-213: a transaction that holds a node's write lock reads that node's
// relationships as other transactions committed them, as it reads the node's
// properties. A peer that creates or deletes a relationship on the node does
// not move the node's own head, so the lock's property refresh does not see
// it; the relationship reads must not depend on that refresh.

const (
	lockedAdjacencyNode  = NodeID("test:a")
	lockedAdjacencyOther = NodeID("test:b")
	lockedAdjacencyThird = NodeID("test:c")
	lockedAdjacencyEdge  = EdgeID("test:a-b")
)

func newLockedAdjacencyEngine(t *testing.T, seedEdge bool) *MemoryEngine {
	t.Helper()
	ctx := t.Context()
	engine := newTestMemoryEngine(t)
	for _, id := range []NodeID{lockedAdjacencyNode, lockedAdjacencyOther, lockedAdjacencyThird} {
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Probe"}, Properties: map[string]interface{}{"id": string(id)}})
		require.NoError(t, err)
	}
	if seedEdge {
		require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: lockedAdjacencyEdge, StartNode: lockedAdjacencyNode, EndNode: lockedAdjacencyOther, Type: "LINK"}))
	}
	return engine
}

// beginPinnedAdjacencyReader opens a transaction and pins its snapshot with a
// read of the node's relationships.
func beginPinnedAdjacencyReader(t *testing.T, engine *MemoryEngine, wantBefore int) *BadgerTransaction {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.Equal(t, wantBefore, len(lockedAdjacencyReads(t, tx)["outgoing"]))
	return tx
}

// lockedAdjacencyReads reads the node's relationships through every
// transaction adjacency route: full outgoing records, outgoing headers, the
// other end's incoming records, and the both-ends lookup.
func lockedAdjacencyReads(t *testing.T, tx *BadgerTransaction) map[string][]string {
	t.Helper()
	ctx := t.Context()
	out, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: lockedAdjacencyNode})
	require.NoError(t, err)
	headers, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: lockedAdjacencyNode, Headers: true})
	require.NoError(t, err)
	between, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Direction: AdjacentBetween, Node: lockedAdjacencyNode, Other: lockedAdjacencyOther})
	require.NoError(t, err)
	incoming, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Direction: AdjacentIncoming, Node: lockedAdjacencyOther})
	require.NoError(t, err)
	return map[string][]string{
		"outgoing":       sortedEdgeIDs(out),
		"headers":        sortedEdgeIDs(headers),
		"between":        sortedEdgeIDs(between),
		"other-incoming": sortedEdgeIDs(incoming),
	}
}

func sortedEdgeIDs(edges []*Edge) []string {
	ids := make([]string, 0, len(edges))
	for _, edge := range edges {
		ids = append(ids, string(edge.ID))
	}
	sort.Strings(ids)
	return ids
}

func TestLockedNodeReadsRelationshipsAPeerCreated(t *testing.T) {
	ctx := t.Context()
	engine := newLockedAdjacencyEngine(t, false)
	tx := beginPinnedAdjacencyReader(t, engine, 0)
	unlocked := beginPinnedAdjacencyReader(t, engine, 0)

	// The peer creates a relationship on the node without writing the node.
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: lockedAdjacencyEdge, StartNode: lockedAdjacencyNode, EndNode: lockedAdjacencyOther, Type: "LINK"}))

	latest, err := tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	require.Nil(t, latest, "a relationship commit does not move the node's own head, so the lock refreshes no property")

	reads := lockedAdjacencyReads(t, tx)
	want := []string{string(lockedAdjacencyEdge)}
	require.Equal(t, want, reads["outgoing"], "full adjacency of the locked node")
	require.Equal(t, want, reads["headers"], "header adjacency of the locked node")
	require.Equal(t, want, reads["between"], "both-ends lookup")
	require.Empty(t, reads["other-incoming"], "the unlocked other end keeps the snapshot")

	stale := lockedAdjacencyReads(t, unlocked)
	require.Empty(t, stale["outgoing"], "a transaction without the lock keeps the snapshot")
	require.Empty(t, stale["headers"], "a transaction without the lock keeps the snapshot")
}

// A between read uses the same snapshot or write-lock authority as the other
// adjacency readers, and a by-ID read resolves every relationship it returns.
func TestLockedNodeBetweenListingAndPointReadAnswerTheSameRelationship(t *testing.T) {
	for _, locked := range []bool{false, true} {
		name := "snapshot"
		if locked {
			name = "write_locked"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			engine := newLockedAdjacencyEngine(t, false)
			tx := beginPinnedAdjacencyReader(t, engine, 0)
			require.NoError(t, engine.CreateEdge(ctx, &Edge{
				ID: lockedAdjacencyEdge, StartNode: lockedAdjacencyNode, EndNode: lockedAdjacencyOther,
				Type: "LINK", Properties: map[string]interface{}{"weight": int64(2)},
			}))
			if locked {
				_, err := tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
				require.NoError(t, err)
			}
			// Do not warm another adjacency reader before the between lookup:
			// doing so would hide a missing authority handoff in this path.
			between, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Direction: AdjacentBetween, Node: lockedAdjacencyNode, Other: lockedAdjacencyOther})
			require.NoError(t, err)
			if !locked {
				require.Empty(t, between, "an unlocked reader retains the snapshot")
				_, err = tx.GetEdge(ctx, lockedAdjacencyEdge)
				require.ErrorIs(t, err, ErrNotFound)
				return
			}
			require.Len(t, between, 1)
			point, err := tx.GetEdge(ctx, between[0].ID)
			require.NoError(t, err, "the point read resolves the relationship returned by the locked listing")
			committed, err := engine.GetEdge(ctx, lockedAdjacencyEdge)
			require.NoError(t, err)
			require.False(t, committed.IsCurrentReadOrigin(), "the engine cache must not inherit transaction read provenance")
			require.True(t, point.IsCurrentReadOrigin(), "the locked listing grants its point read current authority")
			require.False(t, point.IsWriteOwnedReadOrigin(), "the anchor does not write-lock this relationship")
			// Keep exact field equality, including the expected query-only origin;
			// all persisted relationship fields must still match the engine read.
			expected := copyEdge(committed)
			expected.currentReadOrigin = true
			require.Equal(t, expected, point)
		})
	}
}

func TestLockedNodeReadsRelationshipsAPeerDeleted(t *testing.T) {
	ctx := t.Context()
	engine := newLockedAdjacencyEngine(t, true)
	tx := beginPinnedAdjacencyReader(t, engine, 1)
	unlocked := beginPinnedAdjacencyReader(t, engine, 1)

	require.NoError(t, engine.DeleteEdge(ctx, lockedAdjacencyEdge))

	latest, err := tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	require.Nil(t, latest, "a relationship delete does not move the node's own head")

	reads := lockedAdjacencyReads(t, tx)
	require.Empty(t, reads["outgoing"], "the peer's delete is seen")
	require.Empty(t, reads["headers"], "the peer's delete is seen")
	require.Equal(t, []string{string(lockedAdjacencyEdge)}, lockedAdjacencyReads(t, unlocked)["outgoing"], "a transaction without the lock keeps the snapshot")
}

func TestLockedNodeRelationshipReadsKeepTheTransactionsOwnWrites(t *testing.T) {
	ctx := t.Context()
	engine := newLockedAdjacencyEngine(t, true)
	tx := beginPinnedAdjacencyReader(t, engine, 1)

	peerEdge := EdgeID("test:a-c-peer")
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: peerEdge, StartNode: lockedAdjacencyNode, EndNode: lockedAdjacencyThird, Type: "LINK"}))
	_, err := tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)

	ownEdge := EdgeID("test:a-c-own")
	require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: ownEdge, StartNode: lockedAdjacencyNode, EndNode: lockedAdjacencyThird, Type: "LINK"}))
	require.NoError(t, tx.DeleteEdge(ctx, lockedAdjacencyEdge))

	reads := lockedAdjacencyReads(t, tx)
	want := []string{string(ownEdge), string(peerEdge)}
	sort.Strings(want)
	require.Equal(t, want, reads["outgoing"], "own create and own delete over the committed relationships")
	require.Equal(t, want, reads["headers"], "own create and own delete over the committed relationships")
}

// TestLockedNodeRelationshipReadsAreTheSnapshotWithoutALaterCommit: with no
// commit after the snapshot, the lock changes nothing.
func TestLockedNodeRelationshipReadsAreTheSnapshotWithoutALaterCommit(t *testing.T) {
	engine := newLockedAdjacencyEngine(t, true)
	tx := beginPinnedAdjacencyReader(t, engine, 1)
	_, err := tx.LockNodeForWrite(context.Background(), lockedAdjacencyNode)
	require.NoError(t, err)
	require.Equal(t, []string{string(lockedAdjacencyEdge)}, lockedAdjacencyReads(t, tx)["outgoing"])
}

// TestLockedNodeReadsTheOtherEndOfANewRelationship: a peer creates node y and
// the locked node's relationship to it after the snapshot. The relationship
// read returns it, and the transaction reads y as committed; a transaction
// without the lock does neither.
func TestLockedNodeReadsTheOtherEndOfANewRelationship(t *testing.T) {
	ctx := t.Context()
	engine := newLockedAdjacencyEngine(t, false)
	tx := beginPinnedAdjacencyReader(t, engine, 0)
	unlocked := beginPinnedAdjacencyReader(t, engine, 0)

	newEnd := NodeID("test:y")
	_, err := engine.CreateNode(ctx, &Node{ID: newEnd, Labels: []string{"Held"}, Properties: map[string]interface{}{"key": "y"}})
	require.NoError(t, err)
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:a-y", StartNode: lockedAdjacencyNode, EndNode: newEnd, Type: "HAS"}))

	_, err = tx.GetNode(ctx, newEnd)
	require.ErrorIs(t, err, ErrNotFound, "before the lock the new node is outside the snapshot")
	_, err = tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	require.Equal(t, []string{"test:a-y"}, lockedAdjacencyReads(t, tx)["outgoing"])

	for name, read := range map[string]func(context.Context, NodeID) (*Node, error){
		"GetNode":      tx.GetNode,
		"GetQueryNode": tx.GetQueryNode,
		"GetNodeProjected": func(ctx context.Context, id NodeID) (*Node, error) {
			return tx.GetNodeProjected(ctx, id, []string{"key"})
		},
	} {
		node, err := read(ctx, newEnd)
		require.NoError(t, err, name)
		require.Equal(t, []string{"Held"}, node.Labels, name)
		require.Equal(t, "y", node.Properties["key"], name)
	}

	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:y-b", StartNode: newEnd, EndNode: lockedAdjacencyOther, Type: "HAS", Properties: map[string]any{"key": "new"}}))
	match := func(edge *Edge) bool { return edge.Properties["key"] == "new" }
	edges, err := tx.MatchEdgesBetween(ctx, newEnd, lockedAdjacencyOther, "HAS", []string{"key"}, match, SnapshotEdgeMatch)
	require.NoError(t, err)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("test:y-b"), edges[0].ID)
	out, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: newEnd})
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Equal(t, edges[0].ID, out[0].ID)
	other, err := unlocked.ReadEdges(ctx, AdjacentEdgeRead{Node: newEnd})
	require.NoError(t, err)
	require.Empty(t, other)

	_, err = unlocked.GetNode(ctx, newEnd)
	require.ErrorIs(t, err, ErrNotFound, "a transaction without the lock keeps the snapshot")
}

func TestBetweenPropertyMatchingUsesItsOwnSnapshotAndLockAuthority(t *testing.T) {
	ctx := t.Context()
	engine := newLockedAdjacencyEngine(t, false)
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: lockedAdjacencyEdge, StartNode: lockedAdjacencyNode, EndNode: lockedAdjacencyOther, Type: "LINK", Properties: map[string]any{"key": "before", "payload": "old body"}}))
	tx := beginPinnedAdjacencyReader(t, engine, 1)
	before, err := engine.GetEdge(ctx, lockedAdjacencyEdge)
	require.NoError(t, err)
	after := copyEdge(before)
	after.Properties["key"] = "after"
	after.Properties["payload"] = "new body"
	require.NoError(t, engine.UpdateEdge(ctx, EdgeUpdateRequest{Before: before, After: after}))
	match := func(want string) func(*Edge) bool {
		return func(edge *Edge) bool { return edge.Properties["key"] == want }
	}
	current, err := engine.MatchEdgesBetween(ctx, lockedAdjacencyNode, lockedAdjacencyOther, "LINK", []string{"key"}, match("after"), SnapshotEdgeMatch)
	require.NoError(t, err)
	require.Len(t, current, 1, "the peer's replacement is committed and warms the current body cache")
	pinned, err := tx.MatchEdgesBetween(ctx, lockedAdjacencyNode, lockedAdjacencyOther, "LINK", []string{"key"}, match("before"), SnapshotEdgeMatch)
	require.NoError(t, err)
	require.Len(t, pinned, 1)
	require.Equal(t, "old body", pinned[0].Properties["payload"], "accepted candidates retain the complete snapshot body")
	future, err := tx.MatchEdgesBetween(ctx, lockedAdjacencyNode, lockedAdjacencyOther, "LINK", []string{"key"}, match("after"), SnapshotEdgeMatch)
	require.NoError(t, err)
	require.Empty(t, future, "a newer cache image cannot satisfy a snapshot predicate")
	currentMerge, err := tx.MatchEdgesBetween(ctx, lockedAdjacencyNode, lockedAdjacencyOther, "LINK", []string{"key"}, match("after"), CurrentEdgeMatch)
	require.NoError(t, err)
	require.Len(t, currentMerge, 1)
	require.Equal(t, "new body", currentMerge[0].Properties["payload"])
	pinnedAgain, err := tx.MatchEdgesBetween(ctx, lockedAdjacencyNode, lockedAdjacencyOther, "LINK", []string{"key"}, match("before"), SnapshotEdgeMatch)
	require.NoError(t, err)
	require.Len(t, pinnedAgain, 1, "a current MERGE lookup does not replace ordinary snapshot authority")
	_, err = tx.MatchEdgesBetween(ctx, lockedAdjacencyNode, lockedAdjacencyOther, "LINK", nil, match("after"), EdgeMatchReadPolicy(255))
	require.ErrorIs(t, err, ErrInvalidData)
	_, err = tx.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	refreshed, err := tx.MatchEdgesBetween(ctx, lockedAdjacencyNode, lockedAdjacencyOther, "LINK", []string{"key"}, match("after"), SnapshotEdgeMatch)
	require.NoError(t, err)
	require.Len(t, refreshed, 1)
	point, err := tx.GetEdge(ctx, lockedAdjacencyEdge)
	require.NoError(t, err)
	require.Equal(t, "new body", point.Properties["payload"], "matching under the write lock transfers current point authority")
}

func TestRefreshedLockFollowsExistingEndpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 1)
	engine := newLockedAdjacencyEngine(t, false)
	tx := beginPinnedAdjacencyReader(t, engine, 0)
	peer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer peer.Rollback()
	require.NoError(t, peer.SetNamespace("test"))
	_, err = peer.LockNodeForWrite(ctx, lockedAdjacencyNode)
	require.NoError(t, err)
	anchor, err := peer.GetNode(ctx, lockedAdjacencyOther)
	require.NoError(t, err)
	anchor.Properties["status"] = "active"
	require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: anchor, Policy: ClientNodeEdits}))
	for _, edge := range []*Edge{
		{ID: lockedAdjacencyEdge, StartNode: lockedAdjacencyNode, EndNode: lockedAdjacencyOther, Type: "LINK"},
		{ID: "test:second", StartNode: lockedAdjacencyOther, EndNode: lockedAdjacencyThird, Type: "LINK"},
	} {
		require.NoError(t, peer.CreateEdge(ctx, edge))
	}

	read := func() []string {
		edges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: lockedAdjacencyOther})
		require.NoError(t, err)
		return sortedEdgeIDs(edges)
	}
	require.Empty(t, read())
	done := make(chan error, 1)
	go func() { _, err := tx.LockNodeForWrite(ctx, lockedAdjacencyNode); done <- err }()
	select {
	case <-waits:
	case err := <-done:
		t.Fatalf("writer did not wait: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, peer.Commit())
	require.NoError(t, <-done)
	require.Empty(t, read(), "an unrelated read stays pinned until the path is followed")
	first, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: lockedAdjacencyNode})
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, []string{"test:second"}, read())
	require.Nil(t, tx.entityLocks.find(entityWriteLockKey(bufferedNodeEntity, string(lockedAdjacencyOther))))
}
