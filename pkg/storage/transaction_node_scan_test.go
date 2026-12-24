package storage

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// Once a transaction has locked a node and read its relationships, every scan
// of nodes shows the nodes at their other end as its point reads do: changed,
// without the label, and deleted (N152-1049).
func TestNodeScansShowTheOtherEndsOfALockedNodeAsLastCommitted(t *testing.T) {
	const hub, changed, relabeled, deleted = NodeID("test:hub"), NodeID("test:changed"), NodeID("test:relabeled"), NodeID("test:deleted")
	const unrelated, untouched = NodeID("test:unrelated"), NodeID("test:untouched")
	ctx, engine := t.Context(), newTestMemoryEngine(t)
	for _, id := range []NodeID{hub, changed, relabeled, deleted, unrelated, untouched} {
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"n": int64(0)}})
		require.NoError(t, err)
	}
	for i, end := range []NodeID{changed, relabeled, deleted, untouched} {
		require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: EdgeID(fmt.Sprintf("test:edge-%d", i)), StartNode: hub, EndNode: end, Type: "KNOWS"}))
	}
	commit := func(change func(*Node), ids ...NodeID) {
		t.Helper()
		peer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		defer func() { _ = peer.Rollback() }()
		require.NoError(t, peer.SetNamespace("test"))
		for _, id := range ids {
			before, err := peer.GetNode(ctx, id)
			require.NoError(t, err)
			after := copyNode(before)
			change(after)
			require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after}))
		}
		require.NoError(t, peer.Commit())
	}
	setN := func(value int64) func(*Node) { return func(node *Node) { node.Properties["n"] = value } }

	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	_, err = tx.GetNodesByLabel(ctx, "Person") // its snapshot's population is cached from here on
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &Node{ID: "test:other", Labels: []string{"Other"}, Properties: map[string]interface{}{"n": int64(0)}})
	require.NoError(t, err)
	_, err = tx.LockNodeForWrite(ctx, hub)
	require.NoError(t, err)
	edges, err := tx.ReadEdges(ctx, AdjacentEdgeRead{Node: hub})
	require.NoError(t, err)
	require.Len(t, edges, 4)

	commit(setN(7), changed, unrelated)
	commit(func(node *Node) { node.Labels = []string{"Other"} }, relabeled)
	require.NoError(t, engine.DeleteEdge(ctx, "test:edge-2"))
	require.NoError(t, engine.DeleteNode(ctx, deleted))

	person, all := map[NodeID]interface{}{}, map[NodeID]interface{}{}
	for _, id := range []NodeID{hub, changed, relabeled, deleted, unrelated, untouched} {
		node, err := tx.GetNode(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		require.NoError(t, err)
		all[id] = node.Properties["n"]
		if slices.Contains(node.Labels, "Person") {
			person[id] = node.Properties["n"]
		}
	}
	require.Equal(t, map[NodeID]interface{}{hub: int64(0), changed: int64(7), unrelated: int64(0), untouched: int64(0)}, person, "what its point reads show")
	require.Equal(t, map[NodeID]interface{}{hub: int64(0), changed: int64(7), relabeled: int64(0), unrelated: int64(0), untouched: int64(0)}, all)

	collect := func(stream func(func(*Node) error) error) map[NodeID]interface{} {
		got := map[NodeID]interface{}{}
		for _, node := range collectStreamNodes(t, stream) {
			require.NotContains(t, got, node.ID, "shown twice")
			got[node.ID] = node.Properties["n"]
			require.Equal(t, node.ID != unrelated, node.IsCurrentReadOrigin(), "%s: is it the last committed image", node.ID)
		}
		return got
	}
	slice := func(nodes []*Node, err error) func(func(*Node) error) error {
		return func(visit func(*Node) error) error {
			for _, node := range nodes {
				if err := visit(node); err != nil {
					return err
				}
			}
			return err
		}
	}
	for range 2 { // from the store, then from the transaction's caches
		require.Equal(t, person, collect(func(visit func(*Node) error) error {
			return tx.StreamNodesByLabelProjected(ctx, "Person", nil, visit)
		}), "StreamNodesByLabelProjected")
		require.Equal(t, person, collect(func(visit func(*Node) error) error {
			return tx.StreamNodesByLabelProjected(ctx, "Person", []string{"n"}, visit)
		}), "StreamNodesByLabelProjected, one property")
		require.Equal(t, all, collect(func(visit func(*Node) error) error {
			return tx.StreamNodesWithOptions(ctx, StreamNodesOptions{}, visit)
		}), "StreamNodesWithOptions")
		for name, read := range map[string]func() ([]*Node, error){
			"GetNodesByLabel": func() ([]*Node, error) { return tx.GetNodesByLabel(ctx, "Person") },
			"AllNodes":        func() ([]*Node, error) { return tx.AllNodes(ctx) },
		} {
			want := person
			if name == "AllNodes" {
				want = all
			}
			got := map[NodeID]interface{}{}
			for _, node := range collectStreamNodes(t, slice(read())) {
				require.NotContains(t, got, node.ID, "shown twice")
				got[node.ID] = node.Properties["n"]
			}
			require.Equal(t, want, got, name)
		}
	}
	require.Empty(t, tx.pendingNodes, "the images are for reading only")
}

// What the transaction stages while a scan delivers its rows is in the rows that
// follow, also when the scan shows neighbours that others have changed.
func TestNodeScansShowWhatTheTransactionStagesMeanwhile(t *testing.T) {
	const hub, neighbour, created = NodeID("test:hub"), NodeID("test:neighbour"), NodeID("test:created")
	for name, scan := range map[string]func(tx *BadgerTransaction, visit func(*Node) error) error{
		"label": func(tx *BadgerTransaction, visit func(*Node) error) error {
			return tx.StreamNodesByLabelProjected(t.Context(), "Person", nil, visit)
		},
		"label, one property": func(tx *BadgerTransaction, visit func(*Node) error) error {
			return tx.StreamNodesByLabelProjected(t.Context(), "Person", []string{"n"}, visit)
		},
		"all nodes": func(tx *BadgerTransaction, visit func(*Node) error) error {
			return tx.StreamNodesWithOptions(t.Context(), StreamNodesOptions{}, visit)
		},
	} {
		for _, again := range []bool{false, true} { // the second scan can come from the transaction's caches
			t.Run(fmt.Sprintf("%s, scanned before %v", name, again), func(t *testing.T) {
				ctx, engine := t.Context(), newTestMemoryEngine(t)
				people := []NodeID{"test:a", "test:b", "test:c"}
				for _, node := range []*Node{{ID: hub, Labels: []string{"Hub"}}, {ID: neighbour, Labels: []string{"Other"}}} {
					node.Properties = map[string]interface{}{"n": int64(0)}
					_, err := engine.CreateNode(ctx, node)
					require.NoError(t, err)
				}
				for _, id := range people {
					_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"n": int64(0)}})
					require.NoError(t, err)
				}
				require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:edge", StartNode: hub, EndNode: neighbour, Type: "KNOWS"}))
				tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				t.Cleanup(func() { _ = tx.Rollback() })
				require.NoError(t, tx.SetNamespace("test"))
				stage := func(id NodeID, n int64) {
					_, err := tx.LockNodeForWrite(ctx, id)
					require.NoError(t, err)
					node, err := tx.GetNode(ctx, id)
					require.NoError(t, err)
					node.Properties["n"] = n
					require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
				}
				stage(hub, 1)
				_, err = tx.ReadEdges(ctx, AdjacentEdgeRead{Node: hub})
				require.NoError(t, err)
				other, err := engine.GetNode(ctx, neighbour)
				require.NoError(t, err)
				other.Properties["n"] = int64(1)
				require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{After: other, Policy: ClientNodeEdits}))
				if again {
					require.NoError(t, scan(tx, func(*Node) error { return nil }))
				}

				got := map[NodeID]interface{}{}
				var first, deleted NodeID
				require.NoError(t, scan(tx, func(node *Node) error {
					require.NotContains(t, got, node.ID, "shown twice")
					got[node.ID] = node.Properties["n"]
					if first != "" || !slices.Contains(people, node.ID) {
						return nil
					}
					// At the first person: change one of the others, delete the
					// second and create a third.
					first = node.ID
					var rest []NodeID
					for _, id := range people {
						if _, shown := got[id]; !shown {
							rest = append(rest, id)
						}
					}
					stage(rest[0], 9)
					deleted = rest[1]
					require.NoError(t, tx.DeleteGraphNode(ctx, deleted, CascadeEdges))
					_, err := tx.CreateNode(ctx, &Node{ID: created, Labels: []string{"Person"}, Properties: map[string]interface{}{"n": int64(5)}})
					require.NoError(t, err)
					return nil
				}))
				want := map[NodeID]interface{}{first: int64(0), created: int64(5)}
				for _, id := range people {
					if id != first && id != deleted {
						want[id] = int64(9)
					}
				}
				if name == "all nodes" {
					want[hub], want[neighbour] = int64(1), int64(1)
				}
				require.Equal(t, want, got)
			})
		}
	}
}

// A read of current relationships marks the nodes at their other end without
// taking a lock. The label counter is left then, too, if others have changed
// whether one has the label.
func TestCountAgreesWithRowsAfterAReadOfCurrentRelationships(t *testing.T) {
	ctx, engine := t.Context(), newTestMemoryEngine(t)
	for _, node := range []*Node{{ID: "test:hub", Labels: []string{"Hub"}}, {ID: "test:neighbour", Labels: []string{"Person"}}} {
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:edge", StartNode: "test:hub", EndNode: "test:neighbour", Type: "KNOWS"}))
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	_, err = tx.GetNode(ctx, "test:hub")
	require.NoError(t, err)
	neighbour, err := engine.GetNode(ctx, "test:neighbour")
	require.NoError(t, err)
	neighbour.Labels = append(neighbour.Labels, "Fresh")
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{After: neighbour, Policy: ClientNodeEdits}))
	_, err = tx.ReadEdges(ctx, AdjacentEdgeRead{Node: "test:hub", ReadPolicy: CurrentEdgeMatch})
	require.NoError(t, err)
	require.Empty(t, tx.entityLocks.held)

	for label, want := range map[string]struct {
		rows   int
		served bool
	}{"Fresh": {1, false}, "Person": {1, true}, "Hub": {1, true}} {
		rows, err := tx.GetNodesByLabel(ctx, label)
		require.NoError(t, err)
		require.Len(t, rows, want.rows, label)
		request, planned, err := tx.ScopeCountStoreRead(ctx, CountStoreReadRequest{Kind: CountStoreNodesByLabel, Namespace: "test", Name: label})
		require.NoError(t, err)
		require.True(t, planned, label)
		answer, err := engine.ReadCountStore(ctx, request)
		require.NoError(t, err)
		require.Equal(t, want.served, answer.DescribesRows && request.Scope.DescribesSnapshot(), label)
		if want.served {
			require.EqualValues(t, want.rows, answer.Count, label)
		}
	}
}
