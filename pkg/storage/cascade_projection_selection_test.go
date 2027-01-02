package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCascadeIndexProjectionSelectionBoundaries(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		name := "physical"
		if buffered {
			name = "acknowledged"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			var b *BadgerEngine
			if buffered {
				b = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{wal: true, lowMemory: true})
				for _, id := range []NodeID{"test:a", "test:b"} {
					_, err := b.CreateNode(ctx, &Node{ID: id})
					require.NoError(t, err)
				}
			} else {
				b = relationshipUniqueRetentionEngine(t)
			}
			require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
			require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "U", []string{"u"}))
			for _, edge := range []*Edge{
				{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "u": int64(99)}},
				{ID: "test:v", StartNode: "test:a", EndNode: "test:b", Type: "V", Properties: map[string]any{"k": int64(8)}},
			} {
				if buffered {
					created := bufferedWrite(t, b, func(tx *BadgerTransaction) error { return tx.CreateEdge(ctx, edge) })
					require.True(t, created.AcknowledgedBuffered())
				} else {
					require.NoError(t, b.CreateEdge(ctx, edge))
				}
			}
			if buffered {
				state, err := (storedEntityView{acknowledged: b.writeBehind}).bufferedState(ctx, b, bufferedEdgeEntity, "test:e")
				require.NoError(t, err)
				require.True(t, state.found, "control must exercise acknowledged-image selection")
			}
			tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, tx.SetNamespace("test"))
			require.NoError(t, tx.SetImplicit(buffered))
			require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
			for _, facts := range []string{"exact", "missing", "changed-type", "unaligned"} {
				t.Run(facts, func(t *testing.T) {
					op := Operation{Type: OpDeleteNode, NodeID: "test:a", DeletedEdgeIDs: []EdgeID{"test:e", "test:e", "test:absent", "test:absent", "test:v", "test:v"}}
					if facts != "missing" {
						for _, id := range op.DeletedEdgeIDs {
							typ := "T"
							if id == "test:v" {
								typ = "V"
							}
							if facts == "changed-type" {
								typ = "U"
							}
							fact := AffectedFact{EdgeID: id, Type: typ}
							if facts == "unaligned" {
								fact.EdgeID = "test:other"
							}
							op.DeletedEdgeFacts = append(op.DeletedEdgeFacts, fact)
						}
					}
					images, release, err := tx.prepareCascadeIndexProjection(ctx, []Operation{op}, false)
					require.NoError(t, err)
					defer release()
					require.NotNil(t, images.indexImage("test:e"))
					require.Equal(t, "T", images.indexImage("test:e").Type)
					require.Equal(t, map[string]any{"k": int64(7)}, images.indexImage("test:e").Properties)
					require.Nil(t, images.indexImage("test:absent"))
					require.Nil(t, images.indexImage("test:v"))
				})
			}
			require.NoError(t, tx.Commit())
			if buffered {
				require.True(t, tx.AcknowledgedBuffered())
			}
			index := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}]
			ids, err := index.index.LookupFull(ctx, int64(7))
			require.NoError(t, err)
			require.Empty(t, ids)
		})
	}
}
