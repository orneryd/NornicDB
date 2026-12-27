package storage

import (
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// BenchmarkFreelistCreateBatch measures public transactional creates against an
// empty or prepopulated retired-ID list. Seeding is outside the timed section.
func BenchmarkFreelistCreateBatch(b *testing.B) {
	for _, kind := range []byte{freelistKindNode, freelistKindEdge} {
		for _, size := range []int{100, 1000, 5000} {
			for _, reuse := range []bool{false, true} {
				b.Run(fmt.Sprintf("%c/size%d/reuse%t", kind, size, reuse), func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						b.StopTimer()
						engine, err := fixtureowner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{InMemory: true}))
						require.NoError(b, err)
						engine.idDict.setFreelistTTL(time.Nanosecond)
						for _, id := range []NodeID{"test:a", "test:b"} {
							_, err = engine.CreateNode(b.Context(), &Node{ID: id})
							require.NoError(b, err)
						}
						if reuse {
							require.NoError(b, engine.db.Update(func(tx *badger.Txn) error {
								for i := 0; i < size; i++ {
									if err := engine.idDict.stageFreelistNumber(tx, kind, uint64(100+i)); err != nil {
										return err
									}
								}
								return nil
							}))
							for i := 0; i < size; i++ {
								engine.idDict.publishRetiredNumber(kind, uint64(100+i))
							}
							if kind == freelistKindNode {
								engine.idDict.nextNode.Store(uint64(100 + size))
							} else {
								engine.idDict.nextEdge.Store(uint64(100 + size))
							}
						}
						b.StartTimer()
						tx, err := engine.BeginTransaction(b.Context(), OrdinaryBegin)
						require.NoError(b, err)
						for i := 0; i < size; i++ {
							id := fmt.Sprintf("test:created-%d", i)
							if kind == freelistKindNode {
								_, err = tx.CreateNode(b.Context(), &Node{ID: NodeID(id), Labels: []string{"Created"}})
							} else {
								err = tx.CreateEdge(b.Context(), &Edge{ID: EdgeID(id), StartNode: "test:a", EndNode: "test:b", Type: "CREATED"})
							}
							require.NoError(b, err)
						}
						require.NoError(b, tx.Commit())
						b.StopTimer()
						seen := make(map[uint64]bool, size)
						for i := 0; i < size; i++ {
							id := fmt.Sprintf("test:created-%d", i)
							var num uint64
							var ok bool
							if kind == freelistKindNode {
								num, ok = engine.idDict.lookupNodeNumID(NodeID(id))
							} else {
								num, ok = engine.idDict.lookupEdgeNumID(EdgeID(id))
							}
							require.True(b, ok)
							require.False(b, seen[num])
							seen[num] = true
						}
						require.NoError(b, engine.Close())
					}
				})
			}
		}
	}
}
