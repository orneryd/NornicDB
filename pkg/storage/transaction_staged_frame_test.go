package storage

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestTransactionStagedFramesOwnValues(t *testing.T) {
	for _, fixture := range []struct {
		name string
		open func(*testing.T) *BadgerEngine
	}{
		{"ordinary", newTestEngine},
		{"projected", newProjectedBodyCacheTestEngine},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			b := fixture.open(t)
			ctx := t.Context()
			for _, id := range []NodeID{"test:a", "test:b"} {
				_, err := b.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"data": []byte("old")}})
				require.NoError(t, err)
			}
			tx := nor160BeginPinned(t, b, "test")
			// Repeated codec calls and caller edits cannot change an earlier staged frame.
			for _, id := range []NodeID{"test:a", "test:b"} {
				n, err := tx.GetNode(ctx, id)
				require.NoError(t, err)
				data := bytes.Repeat([]byte(id), 4096)
				n.Properties["data"] = data
				require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: n, Policy: ClientNodeEdits}))
				clear(data)
			}
			edge := &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "LINKS", Properties: map[string]any{"data": []byte("initial")}}
			require.NoError(t, tx.CreateEdge(ctx, edge))
			require.NoError(t, tx.Commit())
			require.Nil(t, tx.bodyReader)
			for _, id := range []NodeID{"test:a", "test:b"} {
				n, err := b.GetNode(ctx, id)
				require.NoError(t, err)
				want := bytes.Repeat([]byte(id), 4096)
				require.Equal(t, want, n.Properties["data"])
				if b.projected {
					b.cacheDeleteNode(id, nodeCacheAllForms)
					part, err := b.GetNodeProjected(ctx, id, []string{"data"})
					require.NoError(t, err)
					require.Equal(t, want, part.Properties["data"])
				}
			}
			tx = nor160BeginPinned(t, b, "test")
			edge, err := tx.GetEdge(ctx, edge.ID)
			require.NoError(t, err)
			data := bytes.Repeat([]byte("updated"), 4096)
			edge.Properties["data"] = data
			require.NoError(t, tx.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}))
			clear(data)
			require.NoError(t, tx.Commit())
			got, err := b.GetEdge(ctx, edge.ID)
			require.NoError(t, err)
			require.Equal(t, bytes.Repeat([]byte("updated"), 4096), got.Properties["data"])
		})
	}
}

func BenchmarkNativeUpdateStaging(b *testing.B) {
	ctx := b.Context()
	engine, err := fixtureowner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngineInMemory())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = engine.Close() })
	for _, width := range []int{32, 32 << 10} {
		id := NodeID(fmt.Sprintf("test:n%d", width))
		eID := EdgeID(fmt.Sprintf("test:e%d", width))
		props := map[string]any{"body": strings.Repeat("x", width)}
		if _, err := engine.CreateNode(ctx, &Node{ID: id, Properties: props}); err != nil {
			b.Fatal(err)
		}
		if err := engine.CreateEdge(ctx, &Edge{ID: eID, StartNode: id, EndNode: id, Type: "TEST", Properties: props}); err != nil {
			b.Fatal(err)
		}
		for _, kind := range []string{"node", "edge"} {
			b.Run(fmt.Sprintf("%s-%d", kind, width), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
					if err != nil {
						b.Fatal(err)
					}
					if kind == "node" {
						n, err := tx.GetNode(ctx, id)
						if err != nil {
							b.Fatal(err)
						}
						n.Properties["revision"] = int64(i)
						if err := tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: n, Policy: ClientNodeEdits}); err != nil {
							b.Fatal(err)
						}
					} else {
						e, err := tx.GetEdge(ctx, eID)
						if err != nil {
							b.Fatal(err)
						}
						e.Properties["revision"] = int64(i)
						if err := tx.UpdateEdge(ctx, EdgeUpdateRequest{After: e}); err != nil {
							b.Fatal(err)
						}
					}
					if err := tx.Rollback(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
