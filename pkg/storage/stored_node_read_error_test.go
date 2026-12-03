package storage

import (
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
	require.Contains(t, seen, NodeID("tenant:aaa"))
}
