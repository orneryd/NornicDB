package storage

import (
	"context"
	"errors"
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
		got := engine.requireStoredNodeBodies(t.Context(), []NodeID{id})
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
