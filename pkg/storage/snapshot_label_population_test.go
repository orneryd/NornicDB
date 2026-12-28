package storage

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A transaction keeps the nodes of a label it has scanned up to one bound,
// whole or projected, by their number and by their size. Beyond it the next
// scan reads the same snapshot again, and so does the old version for a write.
func TestTransactionKeepsABoundedLabelPopulation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		nodes, size int
		kept        bool
	}{
		{"a small label", 100, 100, true},
		{"as many nodes as the cache holds", maxSnapshotNodeLabelCacheNodes, 10, true},
		{"one node more", maxSnapshotNodeLabelCacheNodes + 1, 10, false},
		{"few large nodes", 50, maxSnapshotLabelPopulationBytes / 40, false},
	} {
		for _, properties := range [][]string{nil, {"v", "i"}} {
			t.Run(fmt.Sprintf("%s, projected %v", tc.name, properties != nil), func(t *testing.T) {
				engine := newTestEngine(t)
				for start := 0; start < tc.nodes; start += 1000 {
					var batch []*Node
					for i := start; i < min(start+1000, tc.nodes); i++ {
						batch = append(batch, &Node{ID: NodeID(fmt.Sprintf("test:n%05d", i)), Labels: []string{"V"}, Properties: map[string]any{"i": int64(i), "v": strings.Repeat("x", tc.size)}})
					}
					require.NoError(t, engine.BulkCreateNodes(t.Context(), batch))
				}
				tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				require.NoError(t, tx.SetNamespace("test"))
				scan := func() (rows int) {
					seen := map[NodeID]bool{}
					require.NoError(t, tx.StreamNodesByLabelProjected(t.Context(), "V", properties, func(node *Node) error {
						require.Len(t, node.Properties["v"], tc.size)
						require.False(t, seen[node.ID])
						seen[node.ID] = true
						return nil
					}))
					return len(seen)
				}
				require.Equal(t, tc.nodes, scan())
				kept := 0
				for _, population := range tx.snapshotLabelNodes {
					kept += len(population)
				}
				for _, population := range tx.snapshotProjectedLabelNodes {
					kept += len(population)
				}
				if tc.kept {
					require.Equal(t, tc.nodes, kept)
				} else {
					require.Zero(t, kept)
					require.Empty(t, tx.snapshotLabelNodeByID)
				}
				require.LessOrEqual(t, tx.snapshotLabelPopulationBytes, int64(maxSnapshotLabelPopulationBytes))

				// A peer changes the label. The transaction's snapshot does not move.
				require.NoError(t, engine.DeleteNode(t.Context(), "test:n00001"))
				_, err = engine.CreateNode(t.Context(), &Node{ID: "test:peer", Labels: []string{"V"}, Properties: map[string]any{"v": "peer"}})
				require.NoError(t, err)
				require.Equal(t, tc.nodes, scan())
			})
		}
	}
}

// All populations together stay within the bound, also when a visitor starts
// another stream.
func TestNestedLabelScansShareTheBound(t *testing.T) {
	engine := newTestEngine(t)
	const nodes, size = 18, 970_000
	for _, label := range []string{"Outer", "Inner"} {
		for i := range nodes {
			_, err := engine.CreateNode(t.Context(), &Node{ID: NodeID(fmt.Sprintf("test:%s%02d", label, i)), Labels: []string{label}, Properties: map[string]any{"v": strings.Repeat("x", size)}})
			require.NoError(t, err)
		}
	}
	for _, properties := range [][]string{nil, {"v"}} {
		tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		require.NoError(t, tx.SetNamespace("test"))
		seen, inner := 0, 0
		scan := func() {
			seen, inner = 0, 0
			require.NoError(t, tx.StreamNodesByLabelProjected(t.Context(), "Outer", properties, func(*Node) error {
				if seen++; seen < nodes {
					return nil
				}
				return tx.StreamNodesByLabelProjected(t.Context(), "Inner", properties, func(*Node) error { inner++; return nil })
			}))
		}
		scan()
		require.LessOrEqual(t, tx.snapshotLabelPopulationBytes, int64(maxSnapshotLabelPopulationBytes))
		require.Equal(t, 1, len(tx.snapshotLabelNodes)+len(tx.snapshotProjectedLabelNodes), "one of them fits")
		scan()
		require.Equal(t, []int{nodes, nodes}, []int{seen, inner})
		require.NoError(t, tx.Rollback())
	}
}

// A label that a visitor reads again while it is being read is stored and
// charged once.
func TestNestedScanOfTheSameLabelIsChargedOnce(t *testing.T) {
	engine := newTestEngine(t)
	const nodes, size = 20, 100_000
	for i := range nodes {
		_, err := engine.CreateNode(t.Context(), &Node{ID: NodeID(fmt.Sprintf("test:%02d", i)), Labels: []string{"V"}, Properties: map[string]any{"v": strings.Repeat("x", size)}})
		require.NoError(t, err)
	}
	for _, properties := range [][]string{nil, {"v"}} {
		tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		require.NoError(t, tx.SetNamespace("test"))
		inner := 0
		require.NoError(t, tx.StreamNodesByLabelProjected(t.Context(), "V", properties, func(*Node) error {
			return tx.StreamNodesByLabelProjected(t.Context(), "V", properties, func(*Node) error { inner++; return nil })
		}))
		require.Equal(t, nodes*nodes, inner)
		held := int64(0)
		for _, populations := range []map[snapshotLabelCacheKey][]*Node{tx.snapshotLabelNodes, tx.snapshotProjectedLabelNodes} {
			for _, population := range populations {
				for _, node := range population {
					held += EstimateNodeReadCacheBytes(node)
				}
			}
		}
		require.Equal(t, held, tx.snapshotLabelPopulationBytes)
		require.InDelta(t, nodes*size, held, nodes*1000)
		require.NoError(t, tx.Rollback())
	}
}
