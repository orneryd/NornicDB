package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestStoredNodeDecodeFailureIsClassifiedAtScanBoundary(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "tenant:aaa", Labels: []string{"Doc"}})
	require.NoError(t, err)
	require.NoError(t, engine.withUpdate(t.Context(), updateRequest{}, func(txn *badger.Txn) error {
		return txn.Set(nodeKey("tenant:damaged"), []byte("bad node body"))
	}))
	var seen []NodeID
	err = engine.StreamNodesByPrefix(t.Context(), "tenant:", func(node *Node) error {
		seen = append(seen, node.ID)
		return nil
	})
	require.Error(t, err)
	var readErr *StoredNodeReadError
	require.True(t, errors.As(err, &readErr), "%v", err)
	require.Equal(t, NodeID("tenant:damaged"), readErr.ID)
	require.Equal(t, "Neo.DatabaseError.Statement.ExecutionFailed", readErr.BoltErrorCode())
	require.ErrorIs(t, err, readErr.Cause)
	require.Contains(t, readErr.Cause.Error(), "unexpected format byte")
	require.Contains(t, seen, NodeID("tenant:aaa"))

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	err = engine.StreamNodesByPrefix(canceled, "tenant:", func(*Node) error { return nil })
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, ErrInvalidData)
	require.False(t, errors.As(err, &readErr), "cancellation must retain its transient status")
}

func TestStoredNodeDecodeFailureInSparseLabelScanIsDatabaseError(t *testing.T) {
	engine := newTestEngine(t)
	for _, node := range []*Node{
		{ID: "tenant:damaged", Labels: []string{"Doc"}, Properties: map[string]any{"id": "damaged"}},
		{ID: "tenant:other1", Labels: []string{"Other"}},
		{ID: "tenant:other2", Labels: []string{"Other"}},
	} {
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	require.NoError(t, engine.withUpdate(t.Context(), updateRequest{}, func(txn *badger.Txn) error {
		return txn.Set(nodeKey("tenant:damaged"), []byte("bad node body"))
	}))
	engine.nodeCacheMu.Lock()
	engine.resetNodeReadCachesLocked()
	engine.nodeCacheMu.Unlock()

	for name, opts := range map[string]StreamNodesOptions{
		"filtered": {Prefix: "tenant:", Label: "Doc", QueryNodes: true, Projection: []string{"id"}, PropertyFilter: func(map[string]any) bool { return true }},
		"query":    {Prefix: "tenant:", Label: "Doc", QueryNodes: true},
	} {
		t.Run(name, func(t *testing.T) {
			err := engine.StreamNodesWithOptions(t.Context(), opts, func(*Node) error { return nil })
			var readErr *StoredNodeReadError
			require.ErrorAs(t, err, &readErr)
			require.Equal(t, NodeID("tenant:damaged"), readErr.ID)
			require.ErrorIs(t, err, readErr.Cause)
			require.Contains(t, readErr.Cause.Error(), "unexpected format byte")
		})
	}
}
