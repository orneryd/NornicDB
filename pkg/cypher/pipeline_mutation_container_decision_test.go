package cypher

import "testing"

// Selecting an entity from a list may discard unused member identities, but
// must retain the scalar/control reads that decided which list was produced.
func TestMutationSourceContainerSelectionRetainsConstructionDecision(t *testing.T) {
	for _, tc := range []struct{ name, query string }{
		{"case_list", "MATCH (n),(c) WITH CASE WHEN n.kind='item' AND c.allowed THEN [n,c] ELSE [] END AS members WITH head(members) AS chosen WHERE chosen IS NOT NULL CREATE (:DecisionOut {copy:chosen.copy})"},
		{"aggregate_case", "MATCH (n),(c) WITH collect(CASE WHEN n.kind='item' AND c.allowed THEN n ELSE null END) AS members WITH head(members) AS chosen WHERE chosen IS NOT NULL CREATE (:DecisionOut {copy:chosen.copy})"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name:     tc.name,
				seed:     []string{"CREATE (:DecisionItem {kind:'item',copy:7}), (:DecisionControl {allowed:true}), (:DecisionAnchor {x:0})"},
				snapshot: "MATCH (a:DecisionAnchor) RETURN a.x", snapshotRows: [][]interface{}{{int64(0)}},
				peer: "MATCH (c:DecisionControl) SET c.allowed=false", staleWrite: tc.query,
				observeTarget:  "MATCH (out:DecisionOut) RETURN out.copy",
				rejectedTarget: [][]interface{}{}, refreshedTarget: [][]interface{}{}, staleTarget: [][]interface{}{{int64(7)}},
				observePeer: "MATCH (c:DecisionControl) RETURN c.allowed", peerState: [][]interface{}{{false}},
				checkRetry: true, retryTarget: [][]interface{}{},
			})
		})
	}
}
