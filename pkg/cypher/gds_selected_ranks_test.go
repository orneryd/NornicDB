package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// An algorithm reads a node's relationships type by type in the projection's
// type order, targets in order within a type and parallel relationships as
// projected; without typeOrder they come as projected.
func TestGDSSelectedTypeOrder(t *testing.T) {
	projection := newGraphProjection("ranks", "selection")
	projection.NodeIDs = []string{"a", "b", "c"}
	projection.nodeIndex = gdsPositions(projection.NodeIDs)
	projection.Types, projection.relationshipTypeOrder = []string{"R", "S"}, []string{"S", "R"}
	projection.Relationships = []ProjectedRelationship{
		{Source: "a", Target: "c", Type: "R", Properties: map[string]float64{"w": 2}},
		{Source: "a", Target: "b", Type: "R", Properties: map[string]float64{"w": 1}},
		{Source: "a", Target: "b", Type: "R", Properties: map[string]float64{"w": 3}},
		{Source: "a", Target: "c", Type: "S", Properties: map[string]float64{"w": 4}},
		{Source: "a", Target: "b", Type: "S", Properties: map[string]float64{"w": 5}},
	}
	projection.RelationshipPropertyKeys = map[string][]string{"R": {"w"}, "S": {"w"}}
	for _, tc := range []struct {
		name      string
		types     []string
		typeOrder bool
		weights   []float64
	}{
		{"every type", nil, true, []float64{5, 4, 1, 3, 2}},
		{"both types, named the other way round", []string{"R", "S", "R"}, true, []float64{5, 4, 1, 3, 2}},
		{"one type", []string{"R"}, true, []float64{1, 3, 2}},
		{"as projected", nil, false, []float64{2, 1, 3, 4, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			graph, err := selectGDSSubgraph(t.Context(), projection, gdsSelection{relationshipTypes: tc.types, weightProperty: "w", weighted: true, typeOrder: tc.typeOrder})
			require.NoError(t, err)
			weights := make([]float64, len(graph.outgoing[0]))
			for i, edge := range graph.outgoing[0] {
				weights[i] = edge.weight
			}
			require.Equal(t, tc.weights, weights)
		})
	}
}
