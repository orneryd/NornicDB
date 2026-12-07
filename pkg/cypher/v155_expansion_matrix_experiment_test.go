package cypher

import (
	"fmt"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// BenchmarkV155ExpansionMatrix measures the complete public result path on
// two finite graphs. Correctness validation allocations stay outside timing.
func BenchmarkV155ExpansionMatrix(b *testing.B) {
	prior := config.GetParserType()
	config.SetParserType("nornic")
	defer config.SetParserType(prior)
	for _, dense := range []bool{false, true} {
		shape := "sparse"
		if dense {
			shape = "dense"
		}
		b.Run(shape, func(b *testing.B) {
			exec, paths, payload := newV155ExpansionFixture(b, dense)
			ctx := b.Context()
			const pattern = "MATCH p=(s:V155Start {id:0})-[:R]->(m:V155Mid)-[:S]->(l:V155Leaf)"
			for _, c := range []struct {
				name, query string
				rows        int
				path        bool
			}{
				{"count", pattern + " RETURN count(p)", 1, false},
				{"full_paths", pattern + " RETURN p", paths, true},
				{"limited_paths", pattern + " RETURN p LIMIT 10", 10, true},
				{"ordered_top10", pattern + " RETURN m.id,l.id ORDER BY l.id DESC,m.id DESC LIMIT 10", 10, false},
				{"indexed_leaf", "MATCH p=(s:V155Start {id:0})-[:R]->(m:V155Mid)-[:S]->(l:V155Leaf {id:$leaf}) RETURN p", 1, true},
			} {
				if dense && c.name == "indexed_leaf" {
					c.rows = 16
				}
				b.Run(c.name, func(b *testing.B) {
					params := map[string]interface{}{"leaf": int64(255)}
					validate := func(result *ExecuteResult) {
						require.Len(b, result.Rows, c.rows)
						if c.name == "count" {
							require.Equal(b, [][]interface{}{{int64(paths)}}, result.Rows)
							return
						}
						if c.name == "ordered_top10" {
							for i, row := range result.Rows {
								leaf := int64(255 - i)
								mid := leaf / 16
								if dense {
									leaf = 255
									mid = int64(15 - i)
								}
								require.Equal(b, []interface{}{mid, leaf}, row)
							}
							return
						}
						seen := make(map[string]bool, len(result.Rows))
						for _, row := range result.Rows {
							require.Len(b, row, 1)
							image, ok := row[0].(map[string]interface{})
							require.True(b, ok, "path type %T", row[0])
							nodes, edges, hasNodes, hasEdges := pathValueParts(image)
							require.True(b, hasNodes && hasEdges)
							require.Len(b, nodes, 3)
							require.Len(b, edges, 2)
							ns := make([]*storage.Node, 3)
							for i, node := range nodes {
								ns[i], ok = node.(*storage.Node)
								require.True(b, ok)
								require.NotNil(b, ns[i])
							}
							require.Equal(b, int64(0), ns[0].Properties["id"])
							mid, ok := ns[1].Properties["id"].(int64)
							require.True(b, ok)
							leaf, ok := ns[2].Properties["id"].(int64)
							require.True(b, ok)
							require.GreaterOrEqual(b, mid, int64(0))
							require.Less(b, mid, int64(16))
							require.GreaterOrEqual(b, leaf, int64(0))
							require.Less(b, leaf, int64(256))
							if !dense {
								require.Equal(b, leaf/16, mid)
							}
							if c.name == "indexed_leaf" {
								require.Equal(b, int64(255), leaf)
							}
							require.Equal(b, payload, ns[2].Properties["payload"])
							for i, edge := range edges {
								e, valid := edge.(*storage.Edge)
								require.True(b, valid)
								require.NotNil(b, e)
								require.Equal(b, ns[i].ID, e.StartNode)
								require.Equal(b, ns[i+1].ID, e.EndNode)
								require.Equal(b, []string{"R", "S"}[i], e.Type)
							}
							key := fmt.Sprintf("%d:%d", mid, leaf)
							require.False(b, seen[key])
							seen[key] = true
						}
					}
					result, err := exec.Execute(ctx, c.query, params)
					require.NoError(b, err)
					validate(result)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						result, err = exec.Execute(ctx, c.query, params)
						if err != nil {
							b.Fatal(err)
						}
						if len(result.Rows) != c.rows {
							b.Fatalf("rows=%d want=%d", len(result.Rows), c.rows)
						}
					}
					b.StopTimer()
					validate(result)
					b.ReportMetric(float64(c.rows), "rows/op")
				})
			}
		})
	}
}

// newV155ExpansionFixture is shared by public-query and traversal-owner experiments.
// Physical IDs, payloads, indexes and topology are identical for both consumers.
func newV155ExpansionFixture(b testing.TB, dense bool) (*StorageExecutor, int, string) {
	b.Helper()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "test")
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	ctx := b.Context()
	payload := strings.Repeat("x", 512)
	// Stable physical IDs pin adjacency and pre-sort input order in both
	// arms. Odd multipliers produce deterministic non-sorted permutations.
	physicalID := func(i int) storage.NodeID {
		return storage.NodeID(fmt.Sprintf("00000000-0000-4000-8000-%012x", i))
	}
	for _, q := range []string{
		"CREATE CONSTRAINT v155_start FOR (s:V155Start) REQUIRE s.id IS UNIQUE",
		"CREATE CONSTRAINT v155_leaf FOR (l:V155Leaf) REQUIRE l.id IS UNIQUE",
	} {
		_, err := exec.Execute(ctx, q, nil)
		require.NoError(b, err)
	}
	_, err := store.CreateNode(ctx, &storage.Node{ID: physicalID(1), Labels: []string{"V155Start"}, Properties: map[string]interface{}{"id": int64(0)}})
	require.NoError(b, err)
	for mid := 0; mid < 16; mid++ {
		_, err = store.CreateNode(ctx, &storage.Node{ID: physicalID(100 + (mid*7)%16), Labels: []string{"V155Mid"}, Properties: map[string]interface{}{"id": int64(mid)}})
		require.NoError(b, err)
	}
	for leaf := 0; leaf < 256; leaf++ {
		_, err = store.CreateNode(ctx, &storage.Node{ID: physicalID(1000 + (leaf*73)%256), Labels: []string{"V155Leaf"}, Properties: map[string]interface{}{"id": int64(leaf), "payload": payload}})
		require.NoError(b, err)
	}
	for mid := 0; mid < 16; mid++ {
		middle := physicalID(100 + (mid*7)%16)
		require.NoError(b, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(physicalID(5000 + (mid*7)%16)), StartNode: physicalID(1), EndNode: middle, Type: "R"}))
		for leaf := 0; leaf < 256; leaf++ {
			if !dense && leaf/16 != mid {
				continue
			}
			require.NoError(b, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(physicalID(10000 + ((mid*7)%16)*256 + (leaf*73)%256)), StartNode: middle, EndNode: physicalID(1000 + (leaf*73)%256), Type: "S"}))
		}
	}
	paths := 256
	if dense {
		paths = 4096
	}
	count, err := exec.Execute(ctx, "MATCH (n) RETURN count(n)", nil)
	require.NoError(b, err)
	require.Equal(b, [][]interface{}{{int64(273)}}, count.Rows)
	count, err = exec.Execute(ctx, "MATCH ()-[r]->() RETURN count(r)", nil)
	require.NoError(b, err)
	require.Equal(b, [][]interface{}{{int64(paths + 16)}}, count.Rows)
	return exec, paths, payload
}
