package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestGDSAggregationNegativeNodeID: GDS refuses a negative INTEGER node id;
// zero is a valid id. Nothing is registered for the refused graph.
func TestGDSAggregationNegativeNodeID(t *testing.T) {
	gdsFollowUpCatalog(t)
	_, run := newGDSEngineGraph(t, "aggregationnegative")
	_, err := run("RETURN gds.graph.project('negative',-1,null)")
	require.ErrorContains(t, err, "GDS expects node ids to be positive. But got a negative id of `-1`.")
	_, err = run("UNWIND [0,-5] AS t RETURN gds.graph.project('negative',0,t)")
	require.ErrorContains(t, err, "But got a negative id of `-5`.")
	result, err := run("RETURN gds.graph.exists('negative')")
	require.NoError(t, err)
	require.Equal(t, false, result.Rows[0][0])
	result, err = run("RETURN gds.graph.project('zero',0,null).nodeCount")
	require.NoError(t, err)
	require.Equal(t, int64(1), result.Rows[0][0])
}
