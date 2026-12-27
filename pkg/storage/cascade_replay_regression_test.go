package storage

import (
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestCascadeDeleteRecreateRestoresIndexAfterReplay(t *testing.T) {
	for _, mode := range []string{"cascade", "explicit", "cascadeType"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			opts := writeBehindTestOptions{dataDir: t.TempDir(), wal: true, lowMemory: true}
			b := newWriteBehindTestEngine(t, time.Hour, opts)
			s := NewNamespacedEngine(b, "test")
			for _, id := range []NodeID{"a", "b", "c", "d"} {
				_, err := s.CreateNode(ctx, &Node{ID: id})
				require.NoError(t, err)
			}
			props := []string{"k"}
			require.NoError(t, s.GetSchema().AddRangeIndexForEntity("t_k", "T", props, ConstraintEntityRelationship))
			require.NoError(t, s.GetSchema().AddRangeIndexForEntity("u_k", "U", props, ConstraintEntityRelationship))
			require.NoError(t, s.CreateEdge(ctx, &Edge{ID: "e", StartNode: "a", EndNode: "b", Type: "T", Properties: map[string]any{"k": "old"}}))
			require.NoError(t, b.FlushWriteBehind(ctx))
			for _, typ := range []string{"T", "U"} {
				require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", typ, props))
			}
			typ := "T"
			if mode == "cascadeType" {
				typ = "U"
			}
			check := func(b *BadgerEngine, phase string) {
				t.Helper()
				for _, p := range []struct {
					typ, k string
					want   int
				}{{"T", "old", 0}, {typ, "new", 1}} {
					ix := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", p.typ, relationshipPropertyKey(props)}]
					require.NotNil(t, ix)
					ids, err := ix.index.LookupFull(ctx, p.k)
					require.NoError(t, err)
					hits, ok, err := NewNamespacedEngine(b, "test").LookupEdgesByPropertyEquality(ctx, p.typ, props, []any{p.k})
					require.NoError(t, err)
					t.Logf("%s %s.%s ids=%v public=%d indexed=%v", phase, p.typ, p.k, ids, len(hits), ok)
					if len(ids) != p.want || (ok && len(hits) != p.want) {
						t.Errorf("%s %s.%s expected %d IDs and public hits", phase, p.typ, p.k, p.want)
					}
				}
			}
			tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			require.NoError(t, tx.SetNamespace("test"))
			require.NoError(t, tx.SetImplicit(true))
			if mode == "explicit" {
				require.NoError(t, tx.DeleteEdge(ctx, "test:e"))
			} else {
				require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
			}
			require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:c", EndNode: "test:d", Type: typ, Properties: map[string]any{"k": "new"}}))
			require.NoError(t, tx.Commit())
			require.True(t, tx.AcknowledgedBuffered())
			check(b, "ack")
			crashClose(t, b, b.bufferedCommitWAL)
			r := newWriteBehindTestEngine(t, time.Hour, opts)
			_, err = RecoverBufferedCommits(r, r.bufferedCommitWAL)
			require.NoError(t, err)
			e, err := r.GetStoredEdge(ctx, "test:e")
			require.NoError(t, err)
			require.Equal(t, "new", e.Properties["k"])
			check(r, "replay")
		})
	}
}
