package storage

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/orneryd/hbdb"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// Commit tails can persist their counters out of allocation order. Once the
// highest entity is retired, only its free key records the allocation ceiling.
func TestFreelistReopenFloorsCountersAtRetiredNumbers(t *testing.T) {
	for _, kind := range []byte{freelistKindNode, freelistKindEdge} {
		t.Run(string(kind), func(t *testing.T) {
			dir := t.TempDir()
			open := func() *BadgerEngine {
				b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
				require.NoError(t, err)
				t.Cleanup(func() { _ = b.Close() })
				b.idDict.setFreelistTTL(time.Nanosecond)
				return b
			}
			b := open()
			create := func(b *BadgerEngine, name string) uint64 {
				t.Helper()
				if kind == freelistKindNode {
					_, err := b.CreateNode(t.Context(), &Node{ID: NodeID("test:" + name), Labels: []string{"Retired"}})
					require.NoError(t, err)
					n, ok := b.idDict.lookupNodeNumID(NodeID("test:" + name))
					require.True(t, ok)
					return n
				}
				require.NoError(t, b.CreateEdge(t.Context(), &Edge{ID: EdgeID("test:" + name), StartNode: "test:a", EndNode: "test:b", Type: "RETIRED"}))
				n, ok := b.idDict.lookupEdgeNumID(EdgeID("test:" + name))
				require.True(t, ok)
				return n
			}
			if kind == freelistKindEdge {
				for _, id := range []NodeID{"test:a", "test:b"} {
					_, err := b.CreateNode(t.Context(), &Node{ID: id})
					require.NoError(t, err)
				}
			}
			low, high := create(b, "low"), create(b, "high")
			require.Greater(t, high, low)
			// Execute the real post-commit counter owner in the completion order of
			// two concurrent commits: the lower allocation's tail finishes last.
			if kind == freelistKindNode {
				b.idDict.persistCounters(t.Context(), b.db, high, 0)
				b.idDict.persistCounters(t.Context(), b.db, low, 0)
				require.NoError(t, b.DeleteNode(t.Context(), "test:high"))
			} else {
				b.idDict.persistCounters(t.Context(), b.db, 0, high)
				b.idDict.persistCounters(t.Context(), b.db, 0, low)
				require.NoError(t, b.DeleteEdge(t.Context(), "test:high"))
			}
			_, err := b.PruneMVCCVersions(t.Context(), MVCCPruneOptions{})
			require.NoError(t, err)
			count, err := b.idDict.freelistStagedCount(b.db, kind)
			require.NoError(t, err)
			require.Equal(t, 1, count)
			require.NoError(t, b.Close())
			b = open()
			reused, fresh := create(b, "reused"), create(b, "fresh")
			require.Equal(t, high, reused)
			require.Greater(t, fresh, high, "monotonic allocation must not alias a retired number")
			if kind == freelistKindNode {
				nodes, err := b.GetNodesByLabelInScope(t.Context(), "test", "Retired")
				require.NoError(t, err)
				var ids []NodeID
				for _, n := range nodes {
					ids = append(ids, n.ID)
				}
				require.ElementsMatch(t, []NodeID{"test:low", "test:reused", "test:fresh"}, ids)
			} else {
				edges, err := b.ReadAdjacentEdges(t.Context(), AdjacentEdgeRead{Node: "test:a"})
				require.NoError(t, err)
				var ids []EdgeID
				for _, e := range edges {
					ids = append(ids, e.ID)
				}
				require.ElementsMatch(t, []EdgeID{"test:low", "test:reused", "test:fresh"}, ids)
			}
		})
	}
}

// The counter is metadata for an entity already committed. Request cancellation
// and the original semantic decision cannot reject or announce this tail.
func TestIDCounterTailRetainsAcceptedCompletion(t *testing.T) {
	engine := createMVCCBadgerEngine(t)
	request, cancel := context.WithCancel(t.Context())
	called := false
	request = WithPublicationDecision(request, func(context.Context, PublicationIdentity, func() error) error {
		called = true
		return ErrConflict
	})
	cancel()

	const highWater = uint64(41)
	engine.idDict.persistCounters(request, engine.db, highWater, 0)
	require.False(t, called)
	require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(idCounterNodeKey)
		if err != nil {
			return err
		}
		return item.Value(func(value []byte) error {
			require.Len(t, value, 8)
			require.Equal(t, highWater, binary.BigEndian.Uint64(value))
			return nil
		})
	}))
}
