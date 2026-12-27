package storage

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCascadeDeleteRetainsOnlyEqualityIndexValues(t *testing.T) {
	for _, kind := range []string{"none", "range", "text", "point"} {
		t.Run(kind, func(t *testing.T) {
			staged := func(payloadBytes int) int64 {
				b := relationshipUniqueRetentionEngine(t)
				schema := b.GetSchemaForNamespace("test")
				switch kind {
				case "range":
					require.NoError(t, schema.AddRangeIndexForEntity("t_k", "T", []string{"k"}, ConstraintEntityRelationship))
					require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(t.Context(), "test", "T", []string{"k"}))
				case "text", "point":
					indexKind := IndexKindText
					if kind == "point" {
						indexKind = IndexKindPoint
					}
					require.NoError(t, schema.AddTypedIndexForEntity(indexKind, "t_payload", "T", []string{"payload"}, ConstraintEntityRelationship))
				}
				for i := range 128 {
					require.NoError(t, b.CreateEdge(t.Context(), &Edge{ID: EdgeID(fmt.Sprintf("test:e%d", i)), StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"payload": strings.Repeat("x", payloadBytes), "k": int64(i)}}))
				}
				tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, tx.SetNamespace("test"))
				require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:a", CascadeEdges))
				held := tx.StagedMemoryBytes()
				require.NoError(t, tx.Rollback())
				return held
			}
			empty, large := staged(0), staged(8192)
			t.Logf("128relationships index=%s payload=0:%dB payload=8192:%dB", kind, empty, large)
			require.Equal(t, empty, large, "open deletion must not retain relationship payload that no equality posting needs")
		})
	}
}

// A relationship equality index built after staging the delete still owns the
// committed predecessor's posting until that delete publishes.
func TestCascadeDeleteRetiresIndexCreatedWhileOpen(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "later": int64(11)}}))
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
	schema := b.GetSchemaForNamespace("test")
	require.NoError(t, schema.AddRangeIndexForEntity("t_later", "T", []string{"later"}, ConstraintEntityRelationship))
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"later"}))
	key := relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"later"})}
	index := b.relationshipUniqueIndexes.entries[key]
	require.NotNil(t, index)
	before, err := index.index.LookupFull(ctx, int64(11))
	require.NoError(t, err)
	require.Equal(t, []NodeID{"test:e"}, before)
	require.NoError(t, tx.Commit())
	after, err := index.index.LookupFull(ctx, int64(11))
	require.NoError(t, err)
	require.Empty(t, after, "deleted ID must leave the posting, not just be hidden by body filtering")
}
