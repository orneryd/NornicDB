package cypher

import (
	"math"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Answers of the graph functions that differed from GDS 2.13.12.
func newFollowGDSExecutor(t *testing.T) func(query string) ([][]interface{}, error) {
	t.Helper()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "followgds")
	for _, node := range []*storage.Node{
		{ID: "a", Labels: []string{"A"}, Properties: map[string]interface{}{"x": int64(1)}},
		{ID: "b", Labels: []string{"B"}, Properties: map[string]interface{}{"x": int64(2)}},
		{ID: "large", Labels: []string{"V"}, Properties: map[string]interface{}{"v": []int64{9007199254740993, 1}, "w": []int64{9007199254740992, 1}}},
		{ID: "other", Labels: []string{"V"}, Properties: map[string]interface{}{"v": []int64{2, 3}, "w": []int64{2, 3}}},
	} {
		_, err := store.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "large", EndNode: "other", Type: "R"}))
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "s", StartNode: "other", EndNode: "large", Type: "R"}))
	exec := NewStorageExecutor(store)
	gdsOwnProjections(t, exec, "labels", "features")
	run := func(query string) ([][]interface{}, error) {
		result, err := exec.Execute(t.Context(), query, nil)
		if err != nil {
			return nil, err
		}
		return result.Rows, nil
	}
	for _, query := range []string{
		"CALL gds.graph.project('labels', {A: {properties: 'x'}, B: {properties: 'x'}}, '*')",
		"CALL gds.graph.project('features', {V: {properties: ['v', 'w']}}, 'R')",
	} {
		_, err := run(query)
		require.NoError(t, err, query)
	}
	return run
}

// The label argument of gds.util.nodeProperty selects the nodes as well as the
// key: a node without that label in the graph gives null.
func TestGDSNodePropertyOfAnotherLabelIsNull(t *testing.T) {
	run := newFollowGDSExecutor(t)
	rows, err := run("RETURN gds.util.nodeProperty('labels', 'a', 'x', 'A'), gds.util.nodeProperty('labels', 'b', 'x', 'A'), gds.util.nodeProperty('labels', 'a', 'x', 'B'), gds.util.nodeProperty('labels', 'b', 'x', 'B'), gds.util.nodeProperty('labels', 'b', 'x', '*'), gds.util.nodeProperty('labels', 'b', 'x')")
	require.NoError(t, err)
	require.Equal(t, []interface{}{1.0, nil, nil, 2.0, 2.0, 2.0}, rows[0])
}

// FastRP reads a list feature as Doubles: a Long above 2^53 rounds, so it gives
// the embedding of the number it rounds to. The projection keeps it exactly.
func TestGDSFastRPRoundsLargeListFeatures(t *testing.T) {
	run := newFollowGDSExecutor(t)
	embeddings := func(feature string) [][]interface{} {
		t.Helper()
		rows, err := run("CALL gds.fastRP.stream('features', {embeddingDimension: 4, randomSeed: 42, iterationWeights: [1.0], propertyRatio: 1.0, featureProperties: ['" + feature + "']})")
		require.NoError(t, err, feature)
		require.Len(t, rows, 2)
		return rows
	}
	require.Equal(t, embeddings("w"), embeddings("v"))
	rows, err := run("RETURN gds.util.nodeProperty('features', 'large', 'v')")
	require.NoError(t, err)
	require.Equal(t, []interface{}{int64(9007199254740993), int64(1)}, rows[0][0])
}

// GDS's messages and schema print a Double as Java's Double.toString does.
func TestGDSPrintsDoublesAsJava(t *testing.T) {
	run := newFollowGDSExecutor(t)
	for value, want := range map[string]string{"1234567.5": "1234567.5", "10000000.0": "1.0E7", "-0.0001": "-1.0E-4", "-0.00001": "-1.0E-5", "2.0": "2.0"} {
		_, err := run("CALL gds.fastRP.stream('features', {embeddingDimension: 4, propertyRatio: " + value + ", featureProperties: ['v']})")
		require.ErrorContains(t, err, "Value for `propertyRatio` was `"+want+"`, but must be within the range [0.00, 1.00].")
	}
	for value, want := range map[string]string{"1234567.5": "1234567.5", "10000000.0": "1.0E7", "0.0001": "1.0E-4", "0.5": "0.5"} {
		_, err := run("CALL gds.graph.drop('labels')")
		require.NoError(t, err)
		_, err = run("CALL gds.graph.project('labels', {V: {properties: {d: {defaultValue: " + value + "}}}}, {R: {properties: {w: {defaultValue: " + value + "}}}})")
		require.NoError(t, err)
		rows, err := run("CALL gds.graph.list('labels') YIELD schema RETURN schema.nodes.V.d, schema.relationships.R.w")
		require.NoError(t, err)
		require.Equal(t, []interface{}{"Float (DefaultValue(" + want + "), PERSISTENT)", "Float (DefaultValue(" + want + "), PERSISTENT, Aggregation.NONE)"}, rows[0])
	}
	require.Equal(t, "DoubleArray[1.0E7, 1.0E-4, 1234567.5]", gdsJavaValueText([]float64{1e7, 1e-4, 1234567.5}))
}

// An infinite Double is Infinity, in the texts with two decimals, too.
func TestGDSPrintsInfinityAsJava(t *testing.T) {
	run := newFollowGDSExecutor(t)
	for want, value := range map[string]string{"Infinity": "1.0 / 0.0", "-Infinity": "-1.0 / 0.0"} {
		_, err := run("CALL gds.fastRP.stream('features', {embeddingDimension: 4, propertyRatio: " + value + ", featureProperties: ['v']})")
		require.ErrorContains(t, err, "Value for `propertyRatio` was `"+want+"`, but must be within the range [0.00, 1.00].")
		_, err = run("CALL gds.graph.project('labels" + want + "', {A: {properties: {x: {property: 'x', defaultValue: " + value + "}}}}, '*')")
		require.ErrorContains(t, err, "Cannot safely convert "+want+" into an long value")
	}
	require.Equal(t, "Infinity", gdsDefaultText(math.Inf(1), ""))
	require.Equal(t, "DoubleArray[-Infinity, 1.5]", gdsJavaValueText([]float64{math.Inf(-1), 1.5}))
}

// An empty relationshipWeightProperty names no projected property; it doesn't
// ask for an unweighted run.
func TestGDSFastRPEmptyWeightProperty(t *testing.T) {
	run := newFollowGDSExecutor(t)
	_, err := run("CALL gds.fastRP.stream('features', {embeddingDimension: 4, relationshipWeightProperty: ''})")
	require.ErrorContains(t, err, "Relationship weight property `` not found in relationship types ['R']. Properties existing on all relationship types: []")
	_, err = run("CALL gds.fastRP.stream('features', {embeddingDimension: 4, relationshipWeightProperty: null})")
	require.NoError(t, err)
}
