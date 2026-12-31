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
