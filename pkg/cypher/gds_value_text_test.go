package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNodeSimilarityComponentValueMessages(t *testing.T) {
	exec := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "'R'")
	for _, procedure := range []string{"gds.nodeSimilarity.stream", "gds.nodeSimilarity.filtered.stream"} {
		t.Run(procedure, func(t *testing.T) {
			for _, tc := range []struct{ value, want string }{
				{"[1,2]", "Invalid component spec: cannot parse type ArrayList with value [1, 2]"},
				{"{z:1,a:2,k:[1,2],b:'text'}", "Invalid component spec: cannot parse type HashMap with value {a=2, b=text, z=1, k=[1, 2]}"},
				{"[{i:1,b:2,a:3,k:4},{q:1,a:2,z:3},{a:1,q:2,z:3}]", "Invalid component spec: cannot parse type ArrayList with value [{a=3, i=1, b=2, k=4}, {q=1, a=2, z=3}, {a=1, q=2, z=3}]"},
				{"''", "Invalid component spec: expected a valid node property"},
				{"' '", "Invalid component spec: expected a valid node property"},
				{"5", "Invalid component spec: cannot parse type Long with value 5"},
			} {
				t.Run(tc.value, func(t *testing.T) {
					_, err := exec.Execute(t.Context(), "CALL "+procedure+"('rev',{useComponents:"+tc.value+"})", nil)
					require.EqualError(t, err, "Failed to invoke procedure `"+procedure+"`: Caused by: "+tc.want)
				})
			}
		})
	}
}

func TestNodeSimilarityComponentParameterValueMessages(t *testing.T) {
	exec := newGDSSmallGraph(t, make([]map[string]interface{}, 3), []gdsSmallEdge{{"0", "2", "R", nil}, {"1", "2", "R", nil}}, "'N'", "'R'")
	for _, value := range []interface{}{[]interface{}{int64(1), int64(2)}, []int64{1, 2}, [2]int{1, 2}} {
		for _, procedure := range []string{"gds.nodeSimilarity.stream", "gds.nodeSimilarity.filtered.stream"} {
			_, err := exec.Execute(t.Context(), "CALL "+procedure+"('rev',{useComponents:$value})", map[string]interface{}{"value": value})
			require.EqualError(t, err, "Failed to invoke procedure `"+procedure+"`: Caused by: Invalid component spec: cannot parse type ArrayList with value [1, 2]")
		}
	}
}

func TestGDSArgumentText(t *testing.T) {
	for _, tc := range []struct {
		value interface{}
		want  string
	}{
		{nil, "null"},
		{"text", "text"},
		{true, "true"},
		{int32(7), "7"},
		{2.0, "2.0"},
		{[]int64{1, 2}, "[1, 2]"},
		{[]interface{}{true, nil, "text", []int64{1, 2}}, "[true, null, text, [1, 2]]"},
		{map[string]interface{}{}, "{}"},
		{map[string]interface{}{"z": int64(1), "a": int64(2), "k": []int64{1, 2}, "b": "text"}, "{a=2, b=text, z=1, k=[1, 2]}"},
	} {
		for i := 0; i < 10; i++ {
			require.Equal(t, tc.want, gdsArgumentText(t.Context(), tc.value))
		}
	}
}
