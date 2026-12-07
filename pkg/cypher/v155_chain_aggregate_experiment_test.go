package cypher

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// v155ChainAggregateSource is an experimental adapter, not a planner route.
// Both arms use the same traversal, path binding and aggregation owners. Only
// collecting the PathResult slice versus yielding each final path differs.
func v155ChainAggregateSource(ctx context.Context, exec *StorageExecutor, match *TraversalMatch, seeds []*storage.Node, streaming bool) pipelineRowSource {
	return func(yield func(pipelineRow) bool) bool {
		stopped := false
		emit := func(path PathResult) bool {
			stopped = !yield(pipelineRow(exec.pathContextValues(ctx, exec.buildPathContext(path, match))))
			return !stopped
		}
		if streaming {
			exec.traverseChainedGraphYield(ctx, match, seeds, emit)
		} else {
			for _, path := range exec.traverseChainedGraph(ctx, match, seeds) {
				if !emit(path) {
					break
				}
			}
		}
		return !stopped && ctx.Err() == nil && getExpressionFailure(ctx) == nil
	}
}

func TestV155ChainAggregateSeam(t *testing.T) {
	for _, dense := range []bool{false, true} {
		t.Run(fmt.Sprint(dense), func(t *testing.T) {
			exec, paths, payload := newV155ExpansionFixture(t, dense)
			ctx := t.Context()
			const pattern = "p=(s:V155Start {id:0})-[:R]->(m:V155Mid)-[:S]->(l:V155Leaf)"
			seeds, err := exec.getStorage(ctx).GetNodesByLabel(ctx, "V155Start")
			require.NoError(t, err)
			require.Len(t, seeds, 1)
			match := exec.parseTraversalPattern(ctx, pattern)
			require.NotNil(t, match)
			require.True(t, match.IsChained)
			match.PathVariable = "p"
			for _, streaming := range []bool{false, true} {
				source := v155ChainAggregateSource(ctx, exec, match, seeds, streaming)
				result, ok := exec.pipelineApplyReturnSource(ctx, nil, "RETURN count(p)", source, false)
				require.True(t, ok)
				require.Equal(t, [][]interface{}{{int64(paths)}}, result.Rows)
				result, ok = exec.pipelineApplyReturnSource(ctx, nil, "RETURN p", source, false)
				require.True(t, ok)
				require.Len(t, result.Rows, paths)
				seen := make(map[string]bool, paths)
				for _, row := range result.Rows {
					image, valid := row[0].(map[string]interface{})
					require.True(t, valid)
					nodes, edges, nok, eok := pathValueParts(image)
					require.True(t, nok && eok)
					require.Len(t, nodes, 3)
					require.Len(t, edges, 2)
					s := nodes[0].(*storage.Node)
					m := nodes[1].(*storage.Node)
					l := nodes[2].(*storage.Node)
					mid := m.Properties["id"].(int64)
					leaf := l.Properties["id"].(int64)
					require.Equal(t, int64(0), s.Properties["id"])
					require.Equal(t, payload, l.Properties["payload"])
					if !dense {
						require.Equal(t, leaf/16, mid)
					}
					key := fmt.Sprintf("%d:%d", mid, leaf)
					require.False(t, seen[key])
					seen[key] = true
					for i, edge := range edges {
						e := edge.(*storage.Edge)
						require.Equal(t, nodes[i].(*storage.Node).ID, e.StartNode)
						require.Equal(t, nodes[i+1].(*storage.Node).ID, e.EndNode)
					}
				}
			}
		})
	}
}

func BenchmarkV155ChainAggregateSeam(b *testing.B) {
	for _, dense := range []bool{false, true} {
		shape := "sparse"
		if dense {
			shape = "dense"
		}
		b.Run(shape, func(b *testing.B) {
			exec, paths, _ := newV155ExpansionFixture(b, dense)
			ctx := b.Context()
			match := exec.parseTraversalPattern(ctx, "p=(s:V155Start {id:0})-[:R]->(m:V155Mid)-[:S]->(l:V155Leaf)")
			require.NotNil(b, match)
			match.PathVariable = "p"
			seeds, err := exec.getStorage(ctx).GetNodesByLabel(ctx, "V155Start")
			require.NoError(b, err)
			require.Len(b, seeds, 1)
			for _, mode := range []bool{false, true} {
				name := "collect"
				if mode {
					name = "yield"
				}
				b.Run(name, func(b *testing.B) {
					source := v155ChainAggregateSource(ctx, exec, match, seeds, mode)
					check := func() {
						r, ok := exec.pipelineApplyReturnSource(ctx, nil, "RETURN count(p)", source, false)
						if !ok || len(r.Rows) != 1 || r.Rows[0][0] != int64(paths) {
							b.Fatalf("incorrect aggregate: valid=%t result=%+v", ok, r)
						}
					}
					check()
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						check()
					}
					b.StopTimer()
					check()
				})
			}
		})
	}
}
