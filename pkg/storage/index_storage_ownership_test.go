package storage

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRelationshipEqualityIndexHasNoReverseValueTable(t *testing.T) {
	if _, duplicate := reflect.TypeFor[relationshipUniqueIndex]().FieldByName("keys"); duplicate {
		t.Fatal("retained relationship equality index duplicates each relation's keys")
	}
}

func TestRelationshipEqualityIndexRetiresCascadedPostings(t *testing.T) {
	for _, mode := range []string{"native", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			engine := relationshipUniqueRetentionEngine(t)
			ctx := t.Context()
			edge := &Edge{ID: "test:source", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]interface{}{"k": int64(1), "v": int64(2)}}
			require.NoError(t, engine.CreateEdge(ctx, edge))
			for _, properties := range [][]string{{"k"}, {"k", "v"}} {
				require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", properties))
			}
			indexes := []struct {
				idx *relationshipUniqueIndex
				key []interface{}
			}{
				{engine.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}], []interface{}{int64(1)}},
				{engine.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k", "v"})}], []interface{}{int64(1), int64(2)}},
			}
			verify := func(expected []NodeID) {
				t.Helper()
				for _, index := range indexes {
					require.NotNil(t, index.idx)
					found, err := index.idx.index.LookupFull(ctx, index.key...)
					require.NoError(t, err)
					require.ElementsMatch(t, expected, found)
				}
			}
			verify([]NodeID{NodeID(edge.ID)})
			tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			require.NoError(t, tx.SetNamespace("test"))
			require.NoError(t, tx.DeleteGraphNode(ctx, edge.StartNode, CascadeEdges))
			require.NoError(t, tx.Rollback())
			verify([]NodeID{NodeID(edge.ID)})
			if mode == "native" {
				require.NoError(t, engine.DeleteNode(ctx, edge.StartNode))
			} else {
				tx, err = engine.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				require.NoError(t, tx.SetNamespace("test"))
				require.NoError(t, tx.DeleteGraphNode(ctx, edge.StartNode, CascadeEdges))
				require.NoError(t, tx.Commit())
			}
			verify(nil)
			_, err = engine.GetStoredEdge(ctx, edge.ID)
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}

func TestRelationshipEqualityBuildChangesReplaceIntermediateScanImage(t *testing.T) {
	for _, scanned := range []int64{1, 2, 3, 4} {
		ctx := t.Context()
		idx := &relationshipUniqueIndex{
			key:        relationshipUniqueIndexKey{namespace: "test", relType: "T"},
			properties: []string{"id"},
			index:      benchmarkCompositeIndex(1),
		}
		idx.index.Properties = idx.properties
		edge := func(value int64) *Edge {
			return &Edge{ID: "test:e", Type: "T", Properties: map[string]interface{}{"id": value}}
		}
		require.NoError(t, idx.replace(ctx, "test:e", nil, edge(scanned)))
		require.NoError(t, idx.applyBuildChange(ctx, "test:e", relationshipIndexBuildChange{
			firstBefore: edge(1), moreBefore: []*Edge{edge(2), edge(3)}, after: edge(4),
		}))
		for _, old := range []int64{1, 2, 3} {
			ids, err := idx.index.LookupFull(ctx, old)
			require.NoError(t, err)
			require.Empty(t, ids)
		}
		ids, err := idx.index.LookupFull(ctx, int64(4))
		require.NoError(t, err)
		require.Equal(t, []NodeID{"test:e"}, ids)
	}
}
