package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestEndpointExistenceReadUsesStoredReadContract(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	check := func(id NodeID) {
		t.Helper()
		_, want := engine.GetStoredNode(t.Context(), id)
		got := engine.requireStoredNodeBodies(t.Context(), []NodeID{id}, nil)
		if want == nil {
			require.NoError(t, got)
			return
		}
		require.Error(t, got)
		require.Equal(t, want.Error(), got.Error())
		require.Equal(t, errors.Is(want, ErrNotFound), errors.Is(got, ErrNotFound))
	}
	check("nornic:absent")
	writeBehindCommit(t, engine, func(tx *BadgerTransaction) error {
		_, err := tx.CreateNode(t.Context(), &Node{ID: "nornic:pending", Properties: map[string]any{"title": "value"}})
		return err
	})
	check("nornic:pending")
	writeBehindCommit(t, engine, func(tx *BadgerTransaction) error {
		return tx.DeleteGraphNode(t.Context(), "nornic:pending", CascadeEdges)
	})
	check("nornic:pending")

	// A present but malformed record must still raise the decode error. A
	// key-membership-only shortcut would incorrectly admit this endpoint.
	err := engine.withUpdate(context.Background(), updateRequest{}, func(txn *badger.Txn) error { return txn.Set(nodeKey("nornic:corrupt"), []byte{0xff}) })
	require.NoError(t, err)
	_, err = engine.GetStoredNode(t.Context(), "nornic:corrupt")
	require.Error(t, err)
	check("nornic:corrupt")
	require.NoError(t, engine.Close())
	check("nornic:pending")
}

func TestBufferedRelationshipAcceptanceDoesNotFillColdEndpointCache(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	ctx := t.Context()
	for _, id := range []NodeID{"test:source", "test:target"} {
		_, err := engine.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"name": string(id)}})
		require.NoError(t, err)
	}

	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.SetImplicit(true))
	edge := &Edge{ID: "test:link", StartNode: "test:source", EndNode: "test:target", Type: "LINK"}
	require.NoError(t, tx.CreateEdge(ctx, edge))
	engine.cacheDeleteNode(edge.StartNode, nodeCacheAllForms)
	engine.cacheDeleteNode(edge.EndNode, nodeCacheAllForms)

	require.NoError(t, tx.CommitContext(ctx))
	engine.nodeCacheMu.RLock()
	_, sourceCached := engine.nodeCache[edge.StartNode]
	_, targetCached := engine.nodeCache[edge.EndNode]
	engine.nodeCacheMu.RUnlock()
	require.False(t, sourceCached || targetCached, "endpoint validation must not fill the body cache")
	actual, err := engine.GetStoredEdge(ctx, edge.ID)
	require.NoError(t, err)
	require.Equal(t, edge.ID, actual.ID)
}

func TestBulkStoredEndpointValidationRetainsDecodeAndSidecarChecks(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	ctx := t.Context()
	ids := make([]NodeID, snapshotEmbeddingAbsenceProbeReads+1)
	for i := range ids {
		ids[i] = NodeID(fmt.Sprintf("test:n%d", i))
		_, err := engine.CreateNode(ctx, &Node{ID: ids[i], Properties: map[string]any{"value": i}})
		require.NoError(t, err)
		engine.cacheDeleteNode(ids[i], nodeCacheAllForms)
	}
	labels := make(map[NodeID]positionalStoredLabels, len(ids))
	require.NoError(t, engine.requireStoredNodeBodies(ctx, ids, labels))
	require.Len(t, labels, len(ids))

	// Equal token numbers in different namespaces need their own binding.
	// Put an otherwise valid image under a namespace without that binding.
	wrongNamespace := NodeID("other:unbound")
	var image []byte
	require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(nodeKey(ids[0]))
		if err != nil {
			return err
		}
		image, err = item.ValueCopy(nil)
		return err
	}))
	require.NoError(t, engine.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
		return txn.Set(nodeKey(wrongNamespace), image)
	}))
	_, unbound := engine.GetStoredNode(ctx, wrongNamespace)
	require.ErrorContains(t, unbound, "not in dictionary")
	require.EqualError(t, engine.requireStoredNodeBodies(ctx, append(ids, wrongNamespace), labels), unbound.Error())

	last := ids[len(ids)-1]
	require.NoError(t, engine.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
		return txn.Set(embeddingMetaKey(last), []byte{0xff, 0xff})
	}))
	_, want := engine.GetStoredNode(ctx, last)
	require.Error(t, want)
	engine.cacheDeleteNode(last, nodeCacheAllForms)
	got := engine.requireStoredNodeBodies(ctx, ids, labels)
	require.Error(t, got)
	require.EqualError(t, got, want.Error())
}

func TestBufferedProjectionPreservesEndpointSource(t *testing.T) {
	ctx := t.Context()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true, lowMemory: true})
	makeNode := func(id NodeID, key string) *Node {
		return &Node{ID: id, Labels: []string{"Endpoint"}, Properties: map[string]any{"key": key, "payload": "body"}}
	}
	bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
		if _, err := peer.CreateNode(ctx, makeNode("test:stored", "persisted")); err != nil {
			return err
		}
		_, err := peer.CreateNode(ctx, makeNode("test:removed", "old"))
		return err
	})
	require.NoError(t, engine.FlushWriteBehind(context.WithoutCancel(ctx)))
	// Compare the source with the cold point reader, which reads a physical
	// item. A complete write-cache hit has no physical revision to compare.
	engine.cacheDeleteNode("test:stored", nodeCacheAllForms)
	bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
		if _, err := peer.CreateNode(ctx, makeNode("test:pending", "acknowledged")); err != nil {
			return err
		}
		return peer.DeleteGraphNode(ctx, "test:removed", CascadeEdges)
	})
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))

	keys := []NodeID{"test:stored", "test:removed", "test:pending", "test:stored"}
	want := make([]*Node, len(keys))
	for i, id := range keys {
		node, err := tx.GetNodeProjected(ctx, id, []string{"key"})
		if id == "test:removed" {
			require.ErrorIs(t, err, ErrNotFound)
		} else {
			require.NoError(t, err)
			want[i] = node
		}
	}
	got := make([]*Node, len(keys))
	answer, err := tx.ReadBufferedNodeProjection(ctx, keys, []string{"key"}, got)
	require.NoError(t, err)
	require.False(t, answer, "explicit transaction keeps point reads")
	require.NoError(t, tx.SetImplicit(true))
	answer, err = tx.ReadBufferedNodeProjection(ctx, keys, []string{"key"}, got)
	require.NoError(t, err)
	require.True(t, answer)
	for i, node := range got {
		if want[i] == nil {
			require.Nil(t, node)
			continue
		}
		require.Equal(t, want[i].ID, node.ID)
		require.Equal(t, want[i].Labels, node.Labels)
		require.Equal(t, want[i].Properties, node.Properties)
		require.Equal(t, want[i].EmbeddingRevision(), node.EmbeddingRevision(), "node %s", keys[i])
		require.Same(t, engine, node.runtime.embeddingOwner)
	}
	got[0].Properties["key"] = "mutated"
	require.Equal(t, "persisted", got[3].Properties["key"])
	answer, err = tx.ReadBufferedNodeProjection(ctx, []NodeID{"foreign:stored"}, []string{"key"}, make([]*Node, 1))
	require.NoError(t, err)
	require.False(t, answer)
}
