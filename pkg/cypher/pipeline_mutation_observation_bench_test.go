package cypher

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"strconv"
	"strings"
	"testing"
)

// A retained literal is query syntax, not a per-row observation key to copy.
func BenchmarkMutationSourceLongLiteralObservationLookup(b *testing.B) {
	expression := "n.x + '" + strings.Repeat("payload", 8192) + "'"
	row := pipelineRow{"n": &storage.Node{ID: "n", Properties: map[string]interface{}{"x": "value"}}}
	sources := &pipelineRowSources{bindings: map[string][]pipelineEntitySource{"n": {{id: "n"}}}}
	b.ReportAllocs()
	for b.Loop() {
		observed := pipelineExpressionEntitySources(expression, row, sources, nil)
		if len(observed) != 1 || observed[0].id != "n" {
			b.Fatal("source observation changed")
		}
	}
}

// Native-entity lineage inspection must not box an unrelated vector merely to
// establish that its coordinates are scalars.
func BenchmarkMutationSourceTypedScalarContainerClassification(b *testing.B) {
	for _, width := range []int{128, 8192} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			vector := make([]float32, width)
			for i := range vector {
				vector[i] = 1.25
			}
			row := pipelineRow{"vector": vector}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if pipelineBindingIsEntityContainer("vector", row) {
					b.Fatal("a numeric vector is not a native-entity container")
				}
			}
		})
	}
}
