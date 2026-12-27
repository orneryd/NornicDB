package storage

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// BenchmarkCascadeDeleteRetainedHeap keeps the public delete transaction open
// across a GC and reports its live heap growth. Run serially with -benchtime=1x;
// construction and the GC samples are outside the deletion timing.
func BenchmarkCascadeDeleteRetainedHeap(b *testing.B) { benchmarkCascadeDelete(b, false, 50000) }

func BenchmarkCascadeDeleteCommit(b *testing.B) {
	for _, count := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("edges%d", count), func(b *testing.B) { benchmarkCascadeDelete(b, true, count) })
	}
}

func benchmarkCascadeDelete(b *testing.B, commit bool, edgeCount int) {
	for _, indexed := range []bool{false, true} {
		for _, payloadBytes := range []int{0, 1000} {
			b.Run(fmt.Sprintf("indexed%t/payload%d", indexed, payloadBytes), func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					b.StopTimer()
					engine, err := fixtureowner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{InMemory: true}))
					require.NoError(b, err)
					for _, id := range []NodeID{"test:a", "test:b"} {
						_, err = engine.CreateNode(b.Context(), &Node{ID: id})
						require.NoError(b, err)
					}
					for offset := 0; offset < edgeCount; offset += 1000 {
						tx, err := engine.BeginTransaction(b.Context(), OrdinaryBegin)
						require.NoError(b, err)
						for i := offset; i < offset+1000; i++ {
							require.NoError(b, tx.CreateEdge(b.Context(), &Edge{ID: EdgeID(fmt.Sprintf("test:e%d", i)), StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(i), "revision": int64(1), "payload": strings.Repeat("x", payloadBytes)}}))
						}
						require.NoError(b, tx.Commit())
					}
					if indexed {
						schema := engine.GetSchemaForNamespace("test")
						require.NoError(b, schema.AddConstraint(Constraint{Name: "t_unique", Type: ConstraintUnique, EntityType: ConstraintEntityRelationship, Label: "T", Properties: []string{"k"}}))
						require.NoError(b, schema.AddRangeIndexForEntity("t_k_revision", "T", []string{"k", "revision"}, ConstraintEntityRelationship))
						for _, properties := range [][]string{{"k"}, {"k", "revision"}} {
							require.NoError(b, engine.BuildRelationshipPropertyEqualityIndex(b.Context(), "test", "T", properties))
						}
					}
					runtime.GC()
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					b.StartTimer()
					tx, err := engine.BeginTransaction(b.Context(), OrdinaryBegin)
					require.NoError(b, err)
					require.NoError(b, tx.SetNamespace("test"))
					require.NoError(b, tx.DeleteGraphNode(b.Context(), "test:a", CascadeEdges))
					if commit {
						require.NoError(b, tx.Commit())
					}
					b.StopTimer()
					if !commit {
						staged := tx.StagedMemoryBytes()
						runtime.GC()
						runtime.ReadMemStats(&after)
						b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)), "retained-B")
						b.ReportMetric(float64(staged), "staged-B")
						runtime.KeepAlive(tx)
						require.NoError(b, tx.Rollback())
					}

					require.NoError(b, engine.Close())
				}
			})
		}
	}
}
