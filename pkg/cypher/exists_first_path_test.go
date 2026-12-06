package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func seedExistsFirstPaths(t testing.TB, store storage.Engine, width, depth int) {
	t.Helper()
	ctx := t.Context()
	_, err := store.CreateNode(ctx, &storage.Node{ID: "root", Labels: []string{"FirstPathRoot"}})
	require.NoError(t, err)
	previous := []storage.NodeID{"root"}
	for level := 0; level < depth; level++ {
		next := make([]storage.NodeID, width)
		for i := range next {
			next[i] = storage.NodeID(fmt.Sprintf("level-%d-%d", level, i))
			_, err := store.CreateNode(ctx, &storage.Node{ID: next[i], Labels: []string{"FirstPathNode"}, Properties: map[string]interface{}{"k": int64(i)}})
			require.NoError(t, err)
			for _, parent := range previous {
				require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("%s-%s", parent, next[i])), Type: "R", StartNode: parent, EndNode: next[i]}))
			}
		}
		previous = next
	}
}

func TestExistsStopsAfterQualifiedVariableLengthPath(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		for _, shape := range []struct {
			name, pattern string
			maxReads      int64
		}{
			{"single", "(r)-[:R*4]->(n)", 0},
			{"chained", "(r)-[:R]->(m)-[:R*3]->(n)", 0},
			{"first_segment", "(r)-[:R*3]->(m)-[:R]->(n)", 4},
			{"middle_segments", "(r)-[:R]->(a)-[:R]->(m)-[:R]->(z)-[:R]->(n)", 4},
		} {
			t.Run(shape.name, func(t *testing.T) {
				ledger := newNOR406ReadLedger(t)
				store := storage.NewNamespacedEngine(ledger, "first-path")
				seedExistsFirstPaths(t, store, 4, 4)
				exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
				count, err := exec.Execute(t.Context(), "MATCH (r:FirstPathRoot) RETURN COUNT { MATCH "+shape.pattern+" }", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(256)}}, count.Rows)
				fullReads := ledger.snapshot().AdjacencyByType["R"]
				for _, test := range []struct {
					predicate string
					want      bool
				}{
					{"", true}, {" WHERE n.k = 3", true}, {" WHERE n.k = -1", false},
				} {
					ledger.reset()
					result, err := exec.Execute(t.Context(), "MATCH (r:FirstPathRoot) RETURN EXISTS { MATCH "+shape.pattern+test.predicate+" }", nil)
					require.NoError(t, err)
					require.Equal(t, [][]interface{}{{test.want}}, result.Rows)
					if test.want {
						require.Less(t, ledger.snapshot().AdjacencyByType["R"], fullReads, "EXISTS should stop expanding after a qualifying path")
						if shape.maxReads > 0 {
							require.LessOrEqual(t, ledger.snapshot().AdjacencyByType["R"], shape.maxReads, "EXISTS must stop producing chain prefixes after the complete path qualifies")
						}
					}
				}
			})
		}
	})
}

func BenchmarkExistsFirstVariableLengthPath(b *testing.B) {
	benchmarkBoundSubqueryPaths(b, "EXISTS", "(r)-[:R*4]->(n)")
}

func BenchmarkExistsFirstSegmentPath(b *testing.B) {
	benchmarkBoundSubqueryPaths(b, "EXISTS", "(r)-[:R*3]->(m)-[:R]->(n)")
}

func BenchmarkExistsIntermediateSegmentsPath(b *testing.B) {
	benchmarkBoundSubqueryPaths(b, "EXISTS", "(r)-[:R]->(a)-[:R]->(m)-[:R]->(z)-[:R]->(n)")
}

func BenchmarkCountIntermediateSegmentsPath(b *testing.B) {
	benchmarkBoundSubqueryPaths(b, "COUNT", "(r)-[:R]->(a)-[:R]->(m)-[:R]->(z)-[:R]->(n)")
}

func benchmarkBoundSubqueryPaths(b *testing.B, kind, pattern string) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "first-path-bench")
	seedExistsFirstPaths(b, store, 8, 4)
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, test := range []struct {
		name, predicate string
		want            bool
		count           int64
	}{
		{"present", "", true, 4096},
		{"filtered", " WHERE n.k = 7", true, 512},
		{"absent", " WHERE n.k = -1", false, 0},
	} {
		b.Run(test.name, func(b *testing.B) {
			query := "MATCH (r:FirstPathRoot) RETURN " + kind + " { MATCH " + pattern + test.predicate + " }"
			var want interface{} = test.want
			if kind == "COUNT" {
				want = test.count
			}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				result, err := exec.Execute(b.Context(), query, nil)
				if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != want {
					b.Fatalf("unexpected result %v %v", result, err)
				}
			}
		})
	}
}

func TestExistsChainedPathIdentity(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "exists-chain-identity")
		for _, node := range []*storage.Node{{ID: "root", Labels: []string{"ExistsCycleRoot"}}, {ID: "middle"}} {
			_, err := store.CreateNode(t.Context(), node)
			require.NoError(t, err)
		}
		for _, edge := range []*storage.Edge{
			{ID: "out", StartNode: "root", EndNode: "middle", Type: "C"},
			{ID: "back", StartNode: "middle", EndNode: "root", Type: "C"},
			{ID: "self", StartNode: "root", EndNode: "root", Type: "SELF"},
		} {
			require.NoError(t, store.CreateEdge(t.Context(), edge))
		}
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
		for _, tc := range []struct {
			pattern string
			want    bool
		}{
			{"(r)-[:C]->(m)-[:C]->(r)", true},
			{"(r)-[:C]->(m)-[:C]->(m)", false},
			{"(r)-[:SELF]->(m)-[:SELF]->(r)", false},
			{"(r)-[:C]->(m)-[:C*0]->(m)", true},
		} {
			result, err := exec.Execute(t.Context(), "MATCH (r:ExistsCycleRoot) RETURN EXISTS { MATCH "+tc.pattern+" }", nil)
			require.NoError(t, err, tc.pattern)
			require.Equal(t, [][]interface{}{{tc.want}}, result.Rows, tc.pattern)
		}
	})
}

func TestBoundCountStreamQualifiers(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "count-stream")
		seedExistsFirstPaths(t, store, 4, 4)
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
		for _, pattern := range []string{"(r)-[:R*4]->(n)", "(r)-[:R]->(m)-[:R*3]->(n)", "(r)-[:R*3]->(m)-[:R]->(n)", "(r)-[:R]->(a)-[:R]->(m)-[:R]->(z)-[:R]->(n)"} {
			for _, tc := range []struct {
				predicate string
				want      int64
			}{{"", 256}, {" WHERE n.k=3", 64}, {" WHERE n.k=-1", 0}} {
				result, err := exec.Execute(t.Context(), "MATCH (r:FirstPathRoot) RETURN COUNT { MATCH "+pattern+tc.predicate+" }", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{tc.want}}, result.Rows, pattern+tc.predicate)
			}
		}
		result, err := exec.Execute(t.Context(), "MATCH (r:FirstPathRoot),(target:FirstPathNode {k:3}) RETURN COUNT { MATCH (r)-[:R*4]->(target) }", nil)
		require.NoError(t, err)
		require.ElementsMatch(t, [][]interface{}{{int64(0)}, {int64(0)}, {int64(0)}, {int64(64)}}, result.Rows)
	})
}

func TestBoundBindingQualificationControls(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "binding-controls")
		for _, node := range []*storage.Node{
			{ID: "root", Labels: []string{"BindingRoot"}, Properties: map[string]interface{}{"k": int64(0)}},
			{ID: "a", Labels: []string{"BindingTail"}, Properties: map[string]interface{}{"k": int64(1)}},
			{ID: "b", Labels: []string{"BindingTail"}, Properties: map[string]interface{}{"k": int64(2)}},
		} {
			_, err := store.CreateNode(t.Context(), node)
			require.NoError(t, err)
		}
		for i, pair := range [][2]storage.NodeID{{"root", "a"}, {"a", "b"}, {"b", "root"}} {
			require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("r%d", i)), StartNode: pair[0], EndNode: pair[1], Type: "R"}))
		}
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
		for _, tc := range []struct {
			pattern string
			count   int64
		}{
			{"(r)-[:R*0]->(r)", 1}, {"(r)-[:R*2]->(r)", 0}, {"(r)-[:R*3]->(r)", 1},
			{"(r)-[:R]->(m)-[:R]->(r)", 0}, {"(r)-[:R]->(a)-[:R]->(b)-[:R]->(r)", 1},
			{"(r)-[:R*0]->(m)-[:R*0]->(r)", 1},
			{"(r)-[:R]->(n {k:1})", 1}, {"(r)-[:R]->(n {k:2})", 0},
		} {
			for _, kind := range []string{"COUNT", "EXISTS"} {
				result, err := exec.Execute(t.Context(), "MATCH (r:BindingRoot) RETURN "+kind+" { MATCH "+tc.pattern+" }", nil)
				var want interface{} = tc.count
				if kind == "EXISTS" {
					want = tc.count > 0
				}
				require.NoError(t, err, tc.pattern)
				require.Equal(t, [][]interface{}{{want}}, result.Rows, tc.pattern)
			}
		}
		result, err := exec.Execute(t.Context(), "MATCH (r:BindingRoot),()-[bound:R]->() RETURN COUNT { MATCH (r)-[bound:R]->(n) }", nil)
		require.NoError(t, err)
		require.ElementsMatch(t, [][]interface{}{{int64(1)}, {int64(0)}, {int64(0)}}, result.Rows)
		result, err = exec.Execute(t.Context(), "MATCH (r:BindingRoot),(target:BindingTail) RETURN COUNT { MATCH (r)-[:R]->(target) }", nil)
		require.NoError(t, err)
		require.ElementsMatch(t, [][]interface{}{{int64(1)}, {int64(0)}}, result.Rows)
	})
}

func TestChainedSegmentLengthsOwned(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "owned-lengths")
		seedExistsFirstPaths(t, store, 2, 4)
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
		root, err := store.GetNode(t.Context(), "root")
		require.NoError(t, err)
		for _, tc := range []struct {
			pattern string
			lengths []int
		}{
			{"(r)-[:R]->(a)-[:R]->(b)-[:R]->(c)-[:R]->(n)", []int{1, 1, 1, 1}},
			{"(r)-[:R*0]->(z)-[:R*2]->(b)-[:R*2]->(n)", []int{0, 2, 2}},
		} {
			match := exec.parseTraversalPattern(t.Context(), tc.pattern)
			require.NotNil(t, match)
			paths := exec.traverseChainedGraph(t.Context(), match, []*storage.Node{root})
			require.Len(t, paths, 16)
			for _, path := range paths {
				require.Equal(t, tc.lengths, path.SegmentLengths)
				require.Len(t, path.Nodes, 5)
				require.Len(t, path.Relationships, 4)
				require.Equal(t, 4, path.Length)
			}
			paths[0].SegmentLengths[0] = 99
			for _, path := range paths[1:] {
				require.Equal(t, tc.lengths, path.SegmentLengths, "length arrays must be independently owned")
			}
		}
	})
}
