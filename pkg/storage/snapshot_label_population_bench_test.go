package storage

import (
	"fmt"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// BenchmarkLabelScanInTransaction times the first and the second read of all
// nodes of a label in one transaction, whole nodes and a projection.
func BenchmarkLabelScanInTransaction(b *testing.B) {
	for _, nodes := range []int{10, 1000, 10_000, 200_000} {
		engine := fixtureowner.Track(b, NewMemoryEngine(), ErrStorageClosed)
		for start := 0; start < nodes; start += 1000 {
			var batch []*Node
			for i := start; i < min(start+1000, nodes); i++ {
				batch = append(batch, &Node{ID: NodeID(fmt.Sprintf("test:n%06d", i)), Labels: []string{"V"},
					Properties: map[string]any{"i": int64(i), "name": fmt.Sprintf("name %d", i), "text": strings.Repeat("some words ", 20)}})
			}
			require.NoError(b, engine.BulkCreateNodes(b.Context(), batch))
		}
		for _, properties := range [][]string{nil, {"i", "name"}} {
			kind := "whole"
			if properties != nil {
				kind = "projected"
			}
			for _, second := range []bool{false, true} {
				read := "first"
				if second {
					read = "second"
				}
				b.Run(fmt.Sprintf("%d/%s/%s", nodes, kind, read), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						b.StopTimer()
						tx, err := engine.BeginTransaction(b.Context(), OrdinaryBegin)
						require.NoError(b, err)
						require.NoError(b, tx.SetNamespace("test"))
						scan := func() {
							rows := 0
							require.NoError(b, tx.StreamNodesByLabelProjected(b.Context(), "V", properties, func(*Node) error { rows++; return nil }))
							require.Equal(b, nodes, rows)
						}
						if second {
							scan()
						}
						b.StartTimer()
						scan()
						b.StopTimer()
						require.NoError(b, tx.Rollback())
						b.StartTimer()
					}
				})
			}
		}
		require.NoError(b, engine.Close())
	}
}
