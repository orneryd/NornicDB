package storage

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTransactionBodyReaderOwnership(t *testing.T) {
	ctx := t.Context()
	b := newSnapshotBadger(t)
	a := strings.Repeat("a", 32<<10)
	z := strings.Repeat("z", 32<<10)
	for id, body := range map[NodeID]string{"test:a": a, "test:z": z, "test:wide": strings.Repeat("w", 2<<20)} {
		_, err := b.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"body": body}})
		require.NoError(t, err)
	}
	tx := nor160BeginPinned(t, b, "test")
	old, err := tx.GetNode(ctx, "test:a")
	require.NoError(t, err)
	first := tx.bodyReader
	require.NotNil(t, first)
	next, err := tx.GetNode(ctx, "test:z")
	require.NoError(t, err)
	require.Same(t, first, tx.bodyReader)
	require.Equal(t, a, old.Properties["body"])
	require.Equal(t, z, next.Properties["body"])
	next.Properties["new"] = int64(7)
	require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: next, Policy: ClientNodeEdits}))
	require.Same(t, first, tx.bodyReader)
	wide, err := tx.GetNode(ctx, "test:wide")
	require.NoError(t, err)
	require.Len(t, wide.Properties["body"], 2<<20)
	require.Nil(t, tx.bodyReader)
	_, err = tx.GetNode(ctx, "test:a")
	require.NoError(t, err)
	require.NotNil(t, tx.bodyReader)
	_, err = tx.GetNode(ctx, "test:missing")
	require.ErrorIs(t, err, ErrNotFound)
	require.Nil(t, tx.bodyReader)
	_, err = tx.GetNode(ctx, "test:z")
	require.NoError(t, err)
	require.Nil(t, tx.bodyReader, "the staged node must bypass the physical reader")
	_, err = tx.GetNode(ctx, "test:a")
	require.NoError(t, err)
	require.NotNil(t, tx.bodyReader)
	require.NoError(t, tx.Rollback())
	require.Nil(t, tx.bodyReader)
	require.Equal(t, a, old.Properties["body"])
}
