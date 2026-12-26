package cypher

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGDSLouvainSeedTypes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		value     interface{}
		wantError bool
	}{
		{"integer_list", []int64{10, 11}, true},
		{"float_list", []float64{10, 11}, true},
		{"negative_one", int64(-1), true},
		{"negative_two", int64(-2), true},
		{"long_min_missing", int64(-9223372036854775808), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			graphProjections = make(map[string]*GraphProjection)
			other := tc.value
			if _, ok := tc.value.(int64); ok {
				other = int64(2)
			}
			exec, run := newGDSEngineGraph(t, "seedtype", gdsNode("n0", "N", map[string]interface{}{"seed": tc.value}), gdsNode("n1", "N", map[string]interface{}{"seed": other}))
			_, err := run("MATCH (n:N) CREATE (n)-[:R]->(n)")
			require.NoError(t, err)
			_, err = run("CALL gds.graph.project('seeds',{N:{properties:'seed'}},{R:{orientation:'UNDIRECTED'}})")
			require.NoError(t, err)
			_, err = exec.callGdsLouvainStream(t.Context(), []interface{}{"seeds", map[string]interface{}{"seedProperty": "seed"}})
			if tc.wantError {
				require.Error(t, err)
				if tc.name == "integer_list" || tc.name == "float_list" {
					require.ErrorContains(t, err, "does not comprise exclusively of long values")
				}
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestGDSLouvainDirectedCycle(t *testing.T) {
	for _, tc := range []struct {
		orientation string
		want        []int64
	}{
		{"NATURAL", []int64{0, 0, 1}},
		{"REVERSE", []int64{0, 1, 0}},
		{"UNDIRECTED", []int64{0, 0, 0}},
	} {
		t.Run(tc.orientation, func(t *testing.T) {
			graphProjections = make(map[string]*GraphProjection)
			exec, run := newGDSEngineGraph(t, "cycle", gdsNode("n0", "N", nil), gdsNode("n1", "N", nil), gdsNode("n2", "N", nil))
			for _, ends := range [][2]string{{"n0", "n1"}, {"n1", "n2"}, {"n2", "n0"}} {
				_, err := run(fmt.Sprintf("MATCH (a),(b) WHERE id(a)='%s' AND id(b)='%s' CREATE (a)-[:R]->(b)", ends[0], ends[1]))
				require.NoError(t, err)
			}
			_, err := run(fmt.Sprintf("CALL gds.graph.project('seeds','N',{R:{orientation:'%s'}})", tc.orientation))
			require.NoError(t, err)
			result, err := exec.callGdsLouvainStream(t.Context(), []interface{}{"seeds", map[string]interface{}{"consecutiveIds": true, "concurrency": int64(1)}})
			require.NoError(t, err)
			var got []int64
			for _, row := range result.Rows {
				got = append(got, row[1].(int64))
			}
			require.Equal(t, tc.want, got)
		})
	}
}
