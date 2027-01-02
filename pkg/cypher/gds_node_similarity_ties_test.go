package cypher

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Equal scores: which of them topK, bottomK, topN and bottomN keep, and the order
// of the rows, row by row as GDS 2.13.12 gives them. A pair is node1-node2, with
// its score when that is not 1.
func TestNodeSimilarityTiesAsGDS(t *testing.T) {
	exec := newGDSStatementExecutor(t, "ties")
	gdsStatementRows(t, exec, t.Context(), "UNWIND range(1, 6) AS i RETURN gds.graph.project('hub', i, 100).nodeCount")
	gdsStatementRows(t, exec, t.Context(), "UNWIND [[1, 100], [2, 100], [3, 100], [4, 100], [5, 100], [6, 100], [1, 101], [2, 101], [7, 102], [8, 102], [9, 102], [7, 103], [3, 101]] AS r RETURN gds.graph.project('ties', r[0], r[1]).nodeCount")
	for _, tc := range []struct{ graph, stream, config, want string }{
		{"ties", "stream", "", "1-3 1-2 1-6=0.5 1-5=0.5 1-4=0.5 2-3 2-1 2-6=0.5 2-5=0.5 2-4=0.5 3-2 3-1 3-6=0.5 3-5=0.5 3-4=0.5 4-6 4-5 4-3=0.5 4-2=0.5 4-1=0.5 5-6 5-4 5-3=0.5 5-2=0.5 5-1=0.5 6-5 6-4 6-3=0.5 6-2=0.5 6-1=0.5 7-9=0.5 7-8=0.5 8-9 8-7=0.5 9-8 9-7=0.5"},
		{"ties", "stream", "topK: 1", "1-2 2-1 3-1 4-5 5-4 6-4 7-8=0.5 8-9 9-8"},
		{"ties", "stream", "topK: 2", "1-3 1-2 2-3 2-1 3-2 3-1 4-6 4-5 5-6 5-4 6-5 6-4 7-9=0.5 7-8=0.5 8-9 8-7=0.5 9-8 9-7=0.5"},
		{"ties", "stream", "topK: 3", "1-3 1-2 1-4=0.5 2-3 2-1 2-4=0.5 3-2 3-1 3-4=0.5 4-6 4-5 4-3=0.5 5-6 5-4 5-3=0.5 6-5 6-4 6-3=0.5 7-9=0.5 7-8=0.5 8-9 8-7=0.5 9-8 9-7=0.5"},
		{"ties", "stream", "bottomK: 1", "1-4=0.5 2-4=0.5 3-4=0.5 4-1=0.5 5-1=0.5 6-1=0.5 7-8=0.5 8-7=0.5 9-7=0.5"},
		{"ties", "stream", "bottomK: 2", "1-5=0.5 1-4=0.5 2-5=0.5 2-4=0.5 3-5=0.5 3-4=0.5 4-2=0.5 4-1=0.5 5-2=0.5 5-1=0.5 6-2=0.5 6-1=0.5 7-9=0.5 7-8=0.5 8-7=0.5 8-9 9-7=0.5 9-8"},
		{"ties", "stream", "topN: 1", "1-3"},
		{"ties", "stream", "topN: 3", "1-2 2-3 1-3"},
		{"ties", "stream", "topN: 5", "2-3 1-2 3-2 2-1 1-3"},
		{"ties", "stream", "bottomN: 1", "1-6=0.5"},
		{"ties", "stream", "bottomN: 3", "1-5=0.5 1-4=0.5 1-6=0.5"},
		{"ties", "stream", "bottomN: 4", "1-5=0.5 2-6=0.5 1-4=0.5 1-6=0.5"},
		{"ties", "stream", "topK: 2, topN: 4", "2-3 2-1 1-2 1-3"},
		{"ties", "stream", "bottomK: 2, bottomN: 3", "2-5=0.5 1-4=0.5 1-5=0.5"},
		{"ties", "stream", "topK: 2, bottomN: 5", "8-7=0.5 7-8=0.5 9-7=0.5 7-9=0.5 2-3"},
		{"ties", "stream", "bottomK: 2, topN: 4", "9-8 8-9 2-5=0.5 2-4=0.5"},
		{"ties", "stream", "similarityCutoff: 0, topK: 2", "1-3 1-2 2-3 2-1 3-2 3-1 4-6 4-5 5-6 5-4 6-5 6-4 7-9=0.5 7-8=0.5 8-9 8-7=0.5 9-8 9-7=0.5"},
		{"ties", "stream", "similarityCutoff: 0, bottomK: 2", "1-8=0.0 1-7=0.0 2-8=0.0 2-7=0.0 3-8=0.0 3-7=0.0 4-8=0.0 4-7=0.0 5-8=0.0 5-7=0.0 6-8=0.0 6-7=0.0 7-2=0.0 7-1=0.0 8-2=0.0 8-1=0.0 9-2=0.0 9-1=0.0"},
		{"ties", "stream", "similarityCutoff: 0, topN: 4", "1-2 2-1 2-3 1-3"},
		{"ties", "stream", "similarityCutoff: 0, bottomN: 4", "1-8=0.0 2-9=0.0 1-7=0.0 1-9=0.0"},
		{"ties", "filtered.stream", "sourceNodeFilter: [1, 4], topK: 2", "1-3 1-2 4-6 4-5"},
		{"ties", "filtered.stream", "sourceNodeFilter: [4, 1], topN: 3", "1-2 4-6 1-3"},
		{"ties", "filtered.stream", "targetNodeFilter: [6, 5, 2], topK: 2", "1-2 1-5=0.5 2-6=0.5 2-5=0.5 3-2 3-5=0.5 4-6 4-5 5-6 5-2=0.5 6-5 6-2=0.5"},
		{"ties", "filtered.stream", "sourceNodeFilter: 3, targetNodeFilter: [1, 2, 4, 5, 6], topK: 3", "3-2 3-1 3-4=0.5"},
		{"ties", "filtered.stream", "sourceNodeFilter: [1, 2, 3], targetNodeFilter: [4, 5, 6], bottomK: 2, topN: 4", "2-5=0.5 2-4=0.5 1-4=0.5 1-5=0.5"},
		{"hub", "stream", "", "1-4 1-6 1-5 1-3 1-2 2-4 2-6 2-5 2-3 2-1 3-4 3-6 3-5 3-2 3-1 4-3 4-6 4-5 4-2 4-1 5-3 5-6 5-4 5-2 5-1 6-3 6-5 6-4 6-2 6-1"},
		{"hub", "stream", "topK: 2", "1-3 1-2 2-3 2-1 3-2 3-1 4-2 4-1 5-2 5-1 6-2 6-1"},
		{"hub", "stream", "topN: 3", "1-5 1-6 1-4"},
		{"hub", "stream", "topN: 4", "1-5 1-3 1-6 1-4"},
		{"hub", "stream", "bottomN: 3", "1-5 1-6 1-4"},
	} {
		rows := gdsStatementRows(t, exec, t.Context(), "CALL gds.nodeSimilarity."+tc.stream+"('"+tc.graph+"', {"+tc.config+"}) YIELD node1, node2, similarity RETURN node1, node2, similarity")
		pairs := make([]string, len(rows))
		for i, row := range rows {
			pairs[i] = fmt.Sprintf("%v-%v", row[0], row[1])
			if row[2] != 1.0 {
				pairs[i] += fmt.Sprintf("=%.1f", row[2])
			}
		}
		require.Equal(t, tc.want, strings.Join(pairs, " "), "%s {%s}", tc.graph, tc.config)
	}
}

// An empty relationshipTypes selects no relationship and an empty nodeLabels
// every node, for every algorithm, as GDS 2.13.12 has it. A weight property is
// then not asked for in any type.
func TestGDSEmptySelectionsAsGDS(t *testing.T) {
	exec := newGDSStatementExecutor(t, "emptyselection")
	gdsStatementRows(t, exec, t.Context(), "UNWIND [[1, 2, 'A'], [1, 3, 'B'], [4, 2, 'A'], [4, 3, 'B']] AS r RETURN gds.graph.project('two', r[0], r[1], {relationshipType: r[2], relationshipProperties: {w: 2.0}}).nodeCount")
	for _, weight := range []string{"", ", relationshipWeightProperty: 'w'"} {
		none, all := "relationshipTypes: []"+weight, "nodeLabels: []"+weight
		require.Equal(t, [][]interface{}{{int64(1), int64(0)}, {int64(2), int64(1)}, {int64(3), int64(2)}, {int64(4), int64(3)}}, gdsStatementRows(t, exec, t.Context(), "CALL gds.louvain.stream('two', {"+none+"}) YIELD nodeId, communityId RETURN nodeId, communityId"))
		require.Equal(t, [][]interface{}{{int64(1), int64(2)}, {int64(2), int64(1)}, {int64(3), int64(2)}, {int64(4), int64(2)}}, gdsStatementRows(t, exec, t.Context(), "CALL gds.louvain.stream('two', {"+all+"}) YIELD nodeId, communityId RETURN nodeId, communityId"))
		similar := "CALL gds.nodeSimilarity.stream('two', {similarityCutoff: 0, %s}) YIELD node1, node2 RETURN node1, node2"
		require.Empty(t, gdsStatementRows(t, exec, t.Context(), fmt.Sprintf(similar, none)))
		require.Equal(t, [][]interface{}{{int64(1), int64(4)}, {int64(4), int64(1)}}, gdsStatementRows(t, exec, t.Context(), fmt.Sprintf(similar, all)))
		configuration := "CALL gds.fastRP.stats('two', {embeddingDimension: 2, %s}) YIELD nodeCount, configuration RETURN nodeCount, configuration.nodeLabels, configuration.relationshipTypes"
		require.Equal(t, [][]interface{}{{int64(4), []interface{}{"*"}, []interface{}{}}}, gdsStatementRows(t, exec, t.Context(), fmt.Sprintf(configuration, none)))
		require.Equal(t, [][]interface{}{{int64(4), []interface{}{}, []interface{}{"*"}}}, gdsStatementRows(t, exec, t.Context(), fmt.Sprintf(configuration, all)))
	}
}
