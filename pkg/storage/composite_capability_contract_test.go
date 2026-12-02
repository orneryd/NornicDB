package storage

import (
	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"

	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

// newTestCompositeEngine builds the two-constituent fixture over one in-memory
// engine. Callers may name constituent "a"'s access mode so participant
// admission contracts are pinned against this one fixture owner; "a" is
// writable when they do not.
func newTestCompositeEngine(t *testing.T, accessModeA ...string) (*CompositeEngine, *NamespacedEngine, *NamespacedEngine) {
	t.Helper()
	badger, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { _ = badger.Close() })

	mode := "read_write"
	if len(accessModeA) > 0 {
		mode = accessModeA[0]
	}
	nsA := NewNamespacedEngine(badger, "a")
	nsB := NewNamespacedEngine(badger, "b")
	composite := NewCompositeEngine(
		map[string]Engine{"a": nsA, "b": nsB},
		map[string]string{"a": "a", "b": "b"},
		map[string]string{"a": mode, "b": "read_write"},
	)
	return composite, nsA, nsB
}

func TestCompositeCapabilityParity_MVCCAndVisibilityReads(t *testing.T) {
	composite, nsA, nsB := newTestCompositeEngine(t)

	_, err := nsA.CreateNode(t.Context(), &Node{ID: "n-1", Labels: []string{"Doc"}, Properties: map[string]any{"p": int64(1)}})
	require.NoError(t, err)
	_, err = nsB.CreateNode(t.Context(), &Node{ID: "m-1", Labels: []string{"Doc"}, Properties: map[string]any{"p": int64(2), "private": "hidden"}})
	require.NoError(t, err)

	t.Run("latest visible routes by ID", func(t *testing.T) {
		node, err := composite.GetNodeLatestVisible(t.Context(), "n-1")
		require.NoError(t, err)
		require.Equal(t, NodeID("n-1"), node.ID)
		node, err = composite.GetNodeLatestVisible(t.Context(), "m-1")
		require.NoError(t, err)
		require.Equal(t, NodeID("m-1"), node.ID)
		_, err = composite.GetNodeLatestVisible(t.Context(), "missing")
		require.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("heads route by ID and visible-at resolves", func(t *testing.T) {
		headA, err := composite.GetNodeCurrentHead(context.Background(), "n-1")
		require.NoError(t, err)
		require.False(t, headA.Version.IsZero())

		node, err := composite.GetNodeVisibleAt(t.Context(), "n-1", headA.Version)
		require.NoError(t, err)
		require.Equal(t, NodeID("n-1"), node.ID)

		_, err = composite.GetNodeCurrentHead(context.Background(), "missing")
		require.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("label visible-at merges constituents", func(t *testing.T) {
		headA, err := composite.GetNodeCurrentHead(context.Background(), "n-1")
		require.NoError(t, err)
		headB, err := composite.GetNodeCurrentHead(context.Background(), "m-1")
		require.NoError(t, err)
		version := headA.Version
		if headB.Version.Compare(version) > 0 {
			version = headB.Version
		}
		nodes, err := composite.GetNodesByLabelVisibleAt(context.Background(), "Doc", version)
		require.NoError(t, err)
		var ids []NodeID
		for _, node := range nodes {
			ids = append(ids, node.ID)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		require.Equal(t, []NodeID{"m-1", "n-1"}, ids)
	})

	t.Run("label ID iteration preserves constituent namespace", func(t *testing.T) {
		seen := make(map[NodeID]bool)
		require.NoError(t, composite.ForEachNodeIDByLabel(context.Background(), "Doc", func(id NodeID) bool {
			seen[id] = true
			return true
		}))
		require.Len(t, seen, 2)
		require.True(t, seen["4:a:n-1"] && seen["4:b:m-1"])
	})

	t.Run("projected read routes by ID", func(t *testing.T) {
		node, err := composite.GetNodeProjected(t.Context(), "n-1", []string{"p"})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"p": int64(1)}, node.Properties)
		node, err = composite.GetNodeProjected(t.Context(), "m-1", []string{"p"})
		require.NoError(t, err)
		require.Equal(t, NodeID("m-1"), node.ID)
		require.Equal(t, map[string]any{"p": int64(2)}, node.Properties)
	})
}

func TestCompositeCapabilityParity_AggregatesAndBroadcasts(t *testing.T) {
	composite, nsA, nsB := newTestCompositeEngine(t)

	_, err := nsA.CreateNode(t.Context(), &Node{ID: "n-1", Labels: []string{"Doc"}})
	require.NoError(t, err)
	_, err = nsB.CreateNode(t.Context(), &Node{ID: "m-1", Labels: []string{"Other"}})
	require.NoError(t, err)

	t.Run("graph mutation version sums constituents", func(t *testing.T) {
		version, supported, err := composite.GraphMutationVersion()
		require.NoError(t, err)
		require.True(t, supported)
		require.Greater(t, version, uint64(0))
	})

	t.Run("namespaces and schema route", func(t *testing.T) {
		namespaces, err := composite.ListNamespaces()
		require.NoError(t, err)
		require.Contains(t, namespaces, "a")
		require.Contains(t, namespaces, "b")
		schema, err := composite.GetSchemaForNamespace("a")
		require.NoError(t, err)
		require.NotNil(t, schema)
		missing, err := composite.GetSchemaForNamespace("missing")
		require.NoError(t, err)
		require.Nil(t, missing)
	})

	t.Run("pending embeddings count sums", func(t *testing.T) {
		pending, err := composite.PendingEmbeddingsCount()
		require.NoError(t, err)
		require.Equal(t, nsA.PendingEmbeddingsCount()+nsB.PendingEmbeddingsCount(), pending)
	})

	t.Run("shutdown marker broadcasts", func(t *testing.T) {
		require.NoError(t, composite.MarkCleanShutdown(context.Background()))
		consumed, err := composite.ConsumeCleanShutdownMarker(context.Background())
		require.NoError(t, err)
		require.True(t, consumed)
	})

	t.Run("lifecycle broadcasts without panic", func(t *testing.T) {
		require.NoError(t, composite.PauseLifecycle())
		require.NoError(t, composite.ResumeLifecycle())
		status, err := composite.LifecycleStatus()
		require.NoError(t, err)
		require.NotNil(t, status)
	})

	t.Run("iterate nodes merges constituents", func(t *testing.T) {
		count := 0
		require.NoError(t, composite.IterateNodes(func(*Node) bool {
			count++
			return true
		}))
		require.Equal(t, 2, count)
	})

	t.Run("embedding update routes and rejects missing", func(t *testing.T) {
		require.ErrorIs(t, composite.UpdateNodeEmbeddingSidecar(context.Background(), &Node{ID: "missing"}), ErrNotFound)

		node, err := composite.GetNode(t.Context(), "n-1")
		require.NoError(t, err)
		node.ChunkEmbeddings = [][]float32{{0.1, 0.2}}
		node.EmbedMeta = map[string]any{"embedded": true, "chunk_count": 1}
		require.NoError(t, composite.UpdateNodeEmbeddingSidecar(context.Background(), node))

		readback, err := composite.GetNode(t.Context(), "n-1")
		require.NoError(t, err)
		require.NotEmpty(t, readback.ChunkEmbeddings)
	})

	t.Run("events broadcast to constituents", func(t *testing.T) {
		var created []NodeID
		composite.OnNodeCreated(func(node *Node) { created = append(created, node.ID) })
		_, err := nsB.CreateNode(t.Context(), &Node{ID: "m-2", Labels: []string{"Other"}})
		require.NoError(t, err)
		require.Equal(t, []NodeID{"m-2"}, created)
	})
}

// Constituents often share one underlying engine (one Badger per host with
// several namespaces). Event registrations must deduplicate the shared engine
// and translate through every namespace view, so delivery does not depend on
// constituent iteration order and one namespace cannot shadow another.
func TestCompositeEvents_SharedEngineTranslatesEveryNamespace(t *testing.T) {
	composite, nsA, nsB := newTestCompositeEngine(t)

	var created []NodeID
	composite.OnNodeCreated(func(node *Node) { created = append(created, node.ID) })
	_, err := nsA.CreateNode(t.Context(), &Node{ID: "shared-a", Labels: []string{"Doc"}})
	require.NoError(t, err)
	_, err = nsB.CreateNode(t.Context(), &Node{ID: "shared-b", Labels: []string{"Other"}})
	require.NoError(t, err)
	require.ElementsMatch(t, []NodeID{"shared-a", "shared-b"}, created)

	var updated []NodeID
	composite.OnNodeUpdated(func(node *Node) { updated = append(updated, node.ID) })
	require.NoError(t, nsA.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "shared-a", Labels: []string{"Doc"}, Properties: map[string]any{"v": int64(2)}}}))
	require.NoError(t, nsB.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "shared-b", Labels: []string{"Other"}, Properties: map[string]any{"v": int64(3)}}}))
	require.ElementsMatch(t, []NodeID{"shared-a", "shared-b"}, updated)
	var deleted []NodeID
	composite.OnNodeDeleted(func(nodeID NodeID) { deleted = append(deleted, nodeID) })
	require.NoError(t, nsB.DeleteNode(t.Context(), "shared-b"))
	require.Equal(t, []NodeID{"shared-b"}, deleted)

	_, err = nsB.CreateNode(t.Context(), &Node{ID: "shared-b2", Labels: []string{"Other"}})
	require.NoError(t, err)
	_, err = nsB.CreateNode(t.Context(), &Node{ID: "shared-b3", Labels: []string{"Other"}})
	require.NoError(t, err)
	var createdEdges []EdgeID
	composite.OnEdgeCreated(func(edge *Edge) { createdEdges = append(createdEdges, edge.ID) })
	require.NoError(t, nsB.CreateEdge(t.Context(), &Edge{ID: "shared-e", StartNode: "shared-b2", EndNode: "shared-b3", Type: "R"}))
	require.Equal(t, []EdgeID{"shared-e"}, createdEdges)
	var updatedEdges []EdgeID
	composite.OnEdgeUpdated(func(edge *Edge) { updatedEdges = append(updatedEdges, edge.ID) })
	require.NoError(t, nsB.UpdateEdge(t.Context(), EdgeUpdateRequest{After: &Edge{ID: "shared-e", StartNode: "shared-b2", EndNode: "shared-b3", Type: "R", Properties: map[string]any{"v": int64(4)}}}))
	require.Equal(t, []EdgeID{"shared-e"}, updatedEdges)
	var deletedEdges []EdgeID
	composite.OnEdgeDeleted(func(edgeID EdgeID) { deletedEdges = append(deletedEdges, edgeID) })
	require.NoError(t, nsB.DeleteEdge(t.Context(), "shared-e"))
	require.Equal(t, []EdgeID{"shared-e"}, deletedEdges, "one shared constituent subscription, projected once")

	outside := NewNamespacedEngine(nsA.GetInnerEngine(), "outside")
	for _, id := range []NodeID{"x", "y"} {
		_, err := outside.CreateNode(t.Context(), &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, outside.CreateEdge(t.Context(), &Edge{ID: "outside-e", StartNode: "x", EndNode: "y", Type: "R"}))
	require.NoError(t, outside.DeleteEdge(t.Context(), "outside-e"))
	require.NoError(t, outside.DeleteNode(t.Context(), "x"))
	require.Equal(t, []NodeID{"shared-b"}, deleted, "an unregistered namespace cannot leak node deletions")
	require.Equal(t, []EdgeID{"shared-e"}, deletedEdges, "an unregistered namespace cannot leak relationship deletions")
}
