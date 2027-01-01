package storage

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCascadeProjectionSeparatesValidatedHeadersFromIndexImages(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	for _, typ := range []string{"T", "U"} {
		require.NoError(t, b.CreateEdge(ctx, &Edge{ID: EdgeID("test:" + typ), StartNode: "test:a", EndNode: "test:b", Type: typ, Properties: map[string]any{"k": []int64{7, 9}, "payload": strings.Repeat("discard", 1024)}}))
	}
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	stored, err := tx.GetEdge(ctx, "test:T")
	require.NoError(t, err)
	op := Operation{Type: OpDeleteNode, NodeID: "test:a", DeletedEdgeIDs: []EdgeID{"test:T", "test:U", "test:missing", "test:T"}}
	for _, validate := range []bool{false, true} {
		projection, release, err := tx.prepareCascadeIndexProjection(ctx, []Operation{op}, validate)
		require.NoError(t, err)
		release()
		require.Len(t, projection.images, 3, "duplicate IDs share one retained record")
		indexed := projection.indexImage("test:T")
		require.NotNil(t, indexed)
		require.Equal(t, map[string]any{"k": stored.Properties["k"]}, indexed.Properties)
		require.Equal(t, NodeID("test:a"), indexed.StartNode)
		require.Equal(t, NodeID("test:b"), indexed.EndNode)
		require.Nil(t, projection.indexImage("test:U"))
		require.Nil(t, projection.indexImage("test:missing"))
		require.Nil(t, projection.validatedPrimary("test:missing"), "absence must retain MVCC fallback")
		if validate {
			require.Same(t, indexed, projection.validatedPrimary("test:T"), "one compact owned image serves both consumers")
			header := projection.validatedPrimary("test:U")
			require.NotNil(t, header)
			require.Nil(t, header.Properties, "unindexed payload is not retained")
			require.Equal(t, NodeID("test:a"), header.StartNode)
			require.Equal(t, NodeID("test:b"), header.EndNode)
		} else {
			require.Nil(t, projection.validatedPrimary("test:T"), "selected decode does not certify the full body")
			require.Nil(t, projection.validatedPrimary("test:U"))
		}
	}
}
