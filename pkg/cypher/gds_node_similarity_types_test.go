package cypher

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestNodeSimilarityEmptySelections(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", map[string]interface{}{"w": 1.0}}, {"1", "2", "R", map[string]interface{}{"w": 1.0}}}, "'N'", "{R:{properties:'w'}}")
	rows := streamedSimilarities(t, e, "nodeLabels:[]")
	require.Len(t, rows, 2)
	require.Equal(t, 1.0, rows[0][2])
	require.Empty(t, streamedSimilarities(t, e, "relationshipTypes:[]"))
	for _, value := range []float64{math.Inf(1), math.Inf(-1)} {
		_, err := e.Execute(context.Background(), "CALL gds.nodeSimilarity.stream('rev',{similarityCutoff:$cutoff})", map[string]interface{}{"cutoff": value})
		require.Error(t, err)
	}
}

func TestNodeSimilaritySelectedComponentProperty(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "'R'")
	_, err := e.storage.CreateNode(t.Context(), &storage.Node{ID: "3", Labels: []string{"Other"}, Properties: map[string]interface{}{"comp": int64(7)}})
	require.NoError(t, err)
	_, err = e.Execute(context.Background(), "CALL gds.graph.project('selected',{N:{},Other:{properties:'comp'}},'R')", nil)
	require.NoError(t, err)
	for _, procedure := range []string{"gds.nodeSimilarity.stream", "gds.nodeSimilarity.filtered.stream"} {
		t.Run(procedure, func(t *testing.T) {
			_, err := e.Execute(context.Background(), "CALL "+procedure+"('selected',{nodeLabels:['N'],useComponents:'comp'})", nil)
			require.ErrorContains(t, err, "Component property `comp` not found in graph with node properties: [comp]")
		})
	}
}

func TestNodeSimilarityInvalidComponentMessages(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "'R'")
	for _, tc := range []struct{ config, want string }{
		{"useComponents:''", "Invalid component spec: expected a valid node property"},
		{"useComponents:' '", "Invalid component spec: expected a valid node property"},
		{"useComponents:5", "Invalid component spec: cannot parse type Long with value 5"},
	} {
		t.Run(tc.config, func(t *testing.T) {
			_, err := e.Execute(context.Background(), "CALL gds.nodeSimilarity.stream('rev',{"+tc.config+"})", nil)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestNodeSimilarityOutputIDTypes(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "'R'")
	for _, procedure := range []string{"gds.nodeSimilarity.stream", "gds.nodeSimilarity.filtered.stream"} {
		t.Run(procedure, func(t *testing.T) {
			result, err := e.Execute(context.Background(), "CALL "+procedure+"('rev') YIELD node1 WHERE node1 STARTS WITH '0' RETURN node1", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"0"}}, result.Rows)
		})
	}
}

func TestNodeSimilarityPipelineOutputIDTypes(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "'R'")
	for _, procedure := range []string{"gds.nodeSimilarity.stream", "gds.nodeSimilarity.filtered.stream"} {
		t.Run(procedure, func(t *testing.T) {
			result, err := e.Execute(context.Background(), "WITH 1 AS x CALL "+procedure+"('rev') YIELD node1 RETURN size(node1) AS n", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}, {int64(1)}}, result.Rows)
		})
	}
}

func TestNodeSimilarityTypeTraversalOrder(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 4), []gdsSmallEdge{
		{"0", "2", "Z", map[string]interface{}{"w": 2.0}},
		{"0", "2", "a", map[string]interface{}{"w": 1.0}},
		{"1", "2", "A", map[string]interface{}{"w": 1.0}},
		{"1", "3", "A", map[string]interface{}{"w": 1.0}},
	}, "'N'", "{A:{properties:'w'},Z:{properties:'w'},a:{properties:'w'}}")
	for _, tc := range []struct {
		metric string
		score  float64
	}{{"JACCARD", 0.5}, {"OVERLAP", 1.0}} {
		t.Run(tc.metric, func(t *testing.T) {
			rows := streamedSimilarities(t, e, "relationshipWeightProperty:'w',similarityMetric:'"+tc.metric+"'")
			require.Len(t, rows, 2)
			require.Equal(t, tc.score, rows[0][2])
		})
	}
}

func TestNodeSimilarityUnweightedTypeOrder(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 4), []gdsSmallEdge{
		{"0", "2", "A", nil}, {"0", "3", "a", nil}, {"0", "2", "Z", nil}, {"0", "3", "Z", nil},
		{"1", "2", "A", nil}, {"1", "3", "A", nil},
	}, "'N'", "['A','Z','a']")
	rows := streamedSimilarities(t, e, "")
	require.Len(t, rows, 2)
	require.Equal(t, 2.0/3.0, rows[0][2])
	// GDS constructs a different constituent map for the aggregation import.
	// The exact same edges yield 0.5 there, rather than the native list's 2/3.
	_, err := e.Execute(context.Background(), "UNWIND [{s:0,t:2,k:'A'},{s:0,t:3,k:'a'},{s:0,t:2,k:'Z'},{s:0,t:3,k:'Z'},{s:1,t:2,k:'A'},{s:1,t:3,k:'A'}] AS r RETURN gds.graph.project('agg',r.s,r.t,{relationshipType:r.k})", nil)
	require.NoError(t, err)
	result, err := e.Execute(context.Background(), "CALL gds.nodeSimilarity.stream('agg',{concurrency:1})", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 2)
	for _, row := range result.Rows {
		require.Equal(t, 0.5, row[2])
	}
}

func TestNodeSimilaritySelectedFilterLabel(t *testing.T) {
	e := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "'R'")
	_, err := e.storage.CreateNode(t.Context(), &storage.Node{ID: "3", Labels: []string{"Other"}})
	require.NoError(t, err)
	_, err = e.Execute(context.Background(), "CALL gds.graph.project('selectedfilter',['N','Other'],'R')", nil)
	require.NoError(t, err)
	for _, key := range []string{"sourceNodeFilter", "targetNodeFilter"} {
		t.Run(key, func(t *testing.T) {
			_, err := e.Execute(context.Background(), "CALL gds.nodeSimilarity.filtered.stream('selectedfilter',{nodeLabels:['N'],"+key+":'Other'})", nil)
			require.ErrorContains(t, err, "The label `Other` does not exist in the graph")
		})
	}
}

func TestNodeSimilarityDifferentialSweep(t *testing.T) {
	type score struct{ S, T, V string }
	var fixtures []struct {
		Name  string
		Kinds []string
		Edges []struct {
			From, To, Kind string
			W              float64
		}
		Expected, NativeExpected              map[string][]score
		NativeTypeOrder, AggregationTypeOrder []string
	}
	data, err := os.ReadFile("testdata/gds_node_similarity_type_order.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 24)
	for _, fixture := range fixtures {
		t.Run(fixture.Name, func(t *testing.T) {
			edges := make([]gdsSmallEdge, len(fixture.Edges))
			for i, edge := range fixture.Edges {
				edges[i] = gdsSmallEdge{edge.From, edge.To, edge.Kind, map[string]interface{}{"w": edge.W}}
			}
			kinds := make([]string, len(fixture.Kinds))
			for i, k := range fixture.Kinds {
				kinds[i] = k + ":{properties:'w'}"
			}
			e := newGDSSmallGraph(t, make([]map[string]interface{}, 9), edges, "'N'", "{"+strings.Join(kinds, ",")+"}")
			input := make([]interface{}, 0, 9+len(edges))
			for i := 0; i < 9; i++ {
				input = append(input, map[string]interface{}{"s": i, "t": nil, "k": "A", "w": 1.0})
			}
			for _, edge := range fixture.Edges {
				input = append(input, map[string]interface{}{"s": edge.From, "t": edge.To, "k": edge.Kind, "w": edge.W})
			}
			_, err = e.Execute(context.Background(), "UNWIND $rows AS r RETURN gds.graph.project('agg',toInteger(r.s),toInteger(r.t),{relationshipType:r.k,relationshipProperties:{w:r.w}})", map[string]interface{}{"rows": input})
			require.NoError(t, err)
			// Native import and aggregation have different map construction orders.
			// Each reference was captured from GDS using the same import as this run.
			for _, graph := range []struct {
				name      string
				expected  map[string][]score
				typeOrder []string
			}{{"rev", fixture.NativeExpected, fixture.NativeTypeOrder}, {"agg", fixture.Expected, fixture.AggregationTypeOrder}} {
				projection, err := lookupGraphProjection(t.Context(), e.databaseName(), graph.name)
				require.NoError(t, err)
				require.Equal(t, graph.typeOrder, projection.relationshipTypeOrder)
				require.Len(t, graph.expected, 6)
				for key, expected := range graph.expected {
					t.Run(graph.name+"/"+key, func(t *testing.T) {
						metric, weight, _ := strings.Cut(key, "_")
						config := "similarityMetric:'" + metric + "',similarityCutoff:0,topK:100,concurrency:1"
						if weight == "weighted" {
							config += ",relationshipWeightProperty:'w'"
						}
						result, err := e.Execute(context.Background(), "CALL gds.nodeSimilarity.stream('"+graph.name+"',{"+config+"})", nil)
						require.NoError(t, err)
						require.Len(t, result.Rows, len(expected))
						actual := make(map[string]float64)
						for _, row := range result.Rows {
							actual[fmt.Sprint(row[0])+":"+fmt.Sprint(row[1])] = row[2].(float64)
						}
						for _, row := range expected {
							score, err := strconv.ParseFloat(row.V, 64)
							require.NoError(t, err)
							pair := row.S + ":" + row.T
							require.Contains(t, actual, pair)
							require.InDelta(t, score, actual[pair], 1e-12, "pair %s", pair)
						}
					})
				}
			}
		})
	}
}
func TestNodeSimilarityRelationshipMapOrder(t *testing.T) {
	for _, tc := range []struct {
		types  []string
		native int
		want   []string
	}{
		{[]string{"A", "Z", "a"}, 0, []string{"A", "a", "Z"}},
		{[]string{"a", "Z", "A"}, 0, []string{"a", "A", "Z"}},
		{[]string{"A", "Z", "a"}, 3, []string{"a", "A", "Z"}},
		{[]string{"a", "Z", "A"}, 3, []string{"A", "a", "Z"}},
		{[]string{"A", "Z", "a", "AA", "B"}, 5, []string{"a", "A", "B", "Z", "AA"}},
	} {
		require.Equal(t, tc.want, gdsRelationshipTypeOrder(tc.types, tc.native))
	}
}
func TestNodeSimilarityRelationshipMapOrderManyTypes(t *testing.T) {
	types := []string{"A", "Z", "a", "AA", "B", "R", "r", "BB", "Aa", "é", "😀", "RELATION", "KNOWS", "x"}
	require.Equal(t, []string{"A", "a", "B", "RELATION", "KNOWS", "é", "R", "r", "x", "Z", "😀", "AA", "BB", "Aa"}, gdsRelationshipTypeOrder(types, 0))
	require.Equal(t, []string{"a", "A", "B", "KNOWS", "RELATION", "é", "R", "r", "x", "Z", "😀", "Aa", "BB", "AA"}, gdsRelationshipTypeOrder(gdsNativeProjectionMapOrder(types), 28))
}

func TestNodeSimilarityNativeProjectionMapOrder(t *testing.T) {
	types := []string{"A", "Z", "a", "AA", "B", "R", "r", "BB", "Aa", "é", "😀", "RELATION", "KNOWS", "x"}
	require.Equal(t, []string{"AA", "BB", "Aa", "A", "a", "B", "RELATION", "é", "KNOWS", "r", "R", "x", "😀", "Z"}, gdsNativeProjectionMapOrder(types))
	specs := make([]string, len(types))
	for i, name := range types {
		specs[i] = "`" + name + "`:{type:'R',indexInverse:true}"
	}
	exec := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "{"+strings.Join(specs, ",")+"}")
	projection, err := lookupGraphProjection(t.Context(), exec.databaseName(), "rev")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "A", "B", "KNOWS", "RELATION", "é", "R", "r", "x", "Z", "😀", "Aa", "BB", "AA"}, projection.relationshipTypeOrder)
}
