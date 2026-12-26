package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/stretchr/testify/require"
)

var gdsLouvainAllocationStream *ExecuteResult

// The catalog graph is prepared outside the measurement, which includes
// selection, traversal ordering, optimization and emitted rows.
func TestGDSLouvainSingleTypeStreamAllocationBound(t *testing.T) {
	for _, size := range []int{1000, 3000} {
		for _, degree := range []int{8} {
			t.Run(fmt.Sprintf("n%d_d%d", size, degree), func(t *testing.T) {
				gdsFollowUpCatalog(t)
				e, _ := newGDSEngineGraph(t, "independentr3allocation")
				p := newGraphProjection("alloc", e.databaseName())
				p.Labels = []string{"N"}
				p.Types = []string{"R"}
				p.RelationshipPropertyKeys["R"] = []string{"w"}
				for i := 0; i < size; i++ {
					p.NodeIDs = append(p.NodeIDs, fmt.Sprintf("n%06d", i))
				}
				p.nodeIndex = gdsPositions(p.NodeIDs)
				weight := map[string]float64{"w": 1}
				for i := 0; i < size; i++ {
					for j := 1; j <= degree; j++ {
						p.Relationships = append(p.Relationships, ProjectedRelationship{Source: p.NodeIDs[i], Target: p.NodeIDs[(i+j)%size], Type: "R", Properties: weight})
					}
				}
				require.NoError(t, p.publish(t.Context(), localization.CypherGraphProceduresGraphAlreadyExists))
				stream := testing.AllocsPerRun(3, func() {
					var err error
					gdsLouvainAllocationStream, err = e.callGdsLouvainStream(t.Context(), []interface{}{"alloc", map[string]interface{}{"concurrency": int64(1), "relationshipWeightProperty": "w", "maxLevels": int64(1), "maxIterations": int64(1), "consecutiveIds": true}})
					if err != nil {
						t.Fatal(err)
					}
				})
				require.Len(t, gdsLouvainAllocationStream.Rows, size)
				// Selection, the engine and a row take a fixed number of
				// allocations for each node, whatever its relationships are.
				require.LessOrEqual(t, stream, float64(20*size))
			})
		}
	}
}
