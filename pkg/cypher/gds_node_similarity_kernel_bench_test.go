package cypher

import "testing"

// BenchmarkNodeSimilarityKernel compares two 64-neighbour vectors sharing 32
// neighbours. The shared ones go into the graph's buffer, so a score of any
// metric allocates nothing.
func BenchmarkNodeSimilarityKernel(b *testing.B) {
	var left, right []gdsEdge
	for i := 0; i < 64; i++ {
		left = append(left, gdsEdge{target: i, weight: 1 / float64(i+1)})
		right = append(right, gdsEdge{target: i + 32, weight: 1 / float64(i+2)})
	}
	for _, metric := range []string{"JACCARD", "OVERLAP", "COSINE", "RESOURCE_ALLOCATION"} {
		b.Run(metric, func(b *testing.B) {
			graph, err := newSimilarityGraph(b.Context(), 2, 96)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := graph.compare(left, right, metric); err != nil {
					b.Fatal(err)
				}
			}
			if len(graph.shared) != 32 {
				b.Fatalf("shared %d neighbours", len(graph.shared))
			}
		})
	}
}
