package cypher

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"strconv"
	"testing"
)

// Native-entity lineage inspection must not box an unrelated vector merely to
// establish that its coordinates are scalars.
func BenchmarkMutationSourceTypedScalarContainerClassification(b *testing.B) {
	for _, width := range []int{128, 8192} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			vector := make([]float32, width)
			for i := range vector {
				vector[i] = 1.25
			}
			var value interface{} = vector
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				eachHeldImage(value, func(*storage.Node, *storage.Edge) {
					b.Fatal("a numeric vector is not a native-entity container")
				})
			}
		})
	}
}
