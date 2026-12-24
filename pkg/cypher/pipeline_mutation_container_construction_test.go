package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// A scalar computed in a prior WITH may decide how a later container is
// constructed. Selecting one native member from that container must retain the
// scalar binding's required read even though the container's unused member
// identities are replaced by the consumed selection.
func TestMutationSourceContainerSelectionRetainsPriorWithScalarDecision(t *testing.T) {
	runBoundaryMutationFormCase(t, boundaryMutationFormCase{
		name:     "prior_with_scalar_list_construction",
		seed:     []string{"CREATE (:DecisionItem {kind:'item',copy:7}), (:DecisionControl {allowed:true}), (:DecisionAnchor {x:0})"},
		snapshot: "MATCH (a:DecisionAnchor) RETURN a.x", snapshotRows: [][]interface{}{{int64(0)}},
		peer:           "MATCH (c:DecisionControl) SET c.allowed=false",
		staleWrite:     "MATCH (n:DecisionItem),(c) WITH n, c.allowed AS allowed WITH CASE WHEN allowed THEN [n] ELSE [] END AS members WITH head(members) AS chosen WHERE chosen IS NOT NULL CREATE (:DecisionOut {copy:chosen.copy})",
		observeTarget:  "MATCH (out:DecisionOut) RETURN out.copy",
		rejectedTarget: [][]interface{}{}, refreshedTarget: [][]interface{}{}, staleTarget: [][]interface{}{{int64(7)}},
		observePeer: "MATCH (c:DecisionControl) RETURN c.allowed", peerState: [][]interface{}{{false}},
		checkRetry: true, retryTarget: [][]interface{}{},
	})
}

// Every native entity that a value of a row carries is found in it. Typed scalar
// lists are left out without boxing their elements.
func TestMutationSourceEntityContainerClassificationDetectsNativeCarriers(t *testing.T) {
	node := &storage.Node{ID: "n"}
	edge := &storage.Edge{ID: "r"}
	virtual := &storage.Node{ID: "virtual"}
	virtual.SetRuntimeMetadata(storage.NodeRuntimeMetadata{Virtual: true})
	cases := []struct {
		name  string
		value interface{}
		want  bool
	}{
		{"boxed_node", []interface{}{node}, true},
		{"boxed_edge", []interface{}{"scalar", edge}, true},
		{"typed_node_slice", []*storage.Node{node}, true},
		{"typed_edge_slice", []*storage.Edge{edge}, true},
		{"node_array", [1]*storage.Node{node}, true},
		{"edge_array", [1]*storage.Edge{edge}, true},
		{"boxed_scalar", []interface{}{int64(1), "x"}, false},
		{"float_vector", []float32{1, 2}, false},
		{"string_list", []string{"a"}, false},
		{"map_list", []map[string]interface{}{{"x": 1}}, false},
		{"node_value_slice", []storage.Node{{ID: "n"}}, false},
		{"virtual_only", []interface{}{virtual}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := false
			eachHeldImage(tc.value, func(node *storage.Node, edge *storage.Edge) { got = got || !imageIsOwn(node, edge) })
			if got != tc.want {
				t.Fatalf("eachHeldImage(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}
