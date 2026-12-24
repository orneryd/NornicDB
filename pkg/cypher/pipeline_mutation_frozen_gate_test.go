package cypher

import "testing"

// A rechecked live target cannot certify a scalar already materialized from
// that target's old image, even when both reads occur in the same predicate.
func TestMutationSourceFrozenScalarCannotBeCertifiedByCurrentTarget(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		retryCopy   int64
	}{
		{"mixed_predicate", "MATCH(n:Doc{id:'n'}) WITH n,n.limit AS old WHERE n.x>=old SET n.copy=99", 0},
		{"mixed_inline_pattern", "MATCH(n:Doc{id:'n'}) WITH n,n.limit AS old MATCH(n {limit:old}) SET n.copy=99", 99},
		{"aggregate", "MATCH(n:Doc{id:'n'}) WITH n,sum(n.limit) AS old WHERE n.x>=old SET n.copy=99", 0},
		{"call", "MATCH(n:Doc{id:'n'}) CALL(n) { RETURN n.limit AS old } WITH n,old WHERE n.x>=old SET n.copy=99", 0},
		{"unwind", "MATCH(n:Doc{id:'n'}) UNWIND [n.limit] AS old WITH n,old WHERE n.x>=old SET n.copy=99", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Doc{id:'n',x:10,limit:0,copy:0})"},
				snapshot: "MATCH(n:Doc{id:'n'}) RETURN n.x,n.limit", snapshotRows: [][]interface{}{{int64(10), int64(0)}},
				peer: "MATCH(n:Doc{id:'n'}) SET n.limit=20", staleWrite: tc.query,
				observeTarget: "MATCH(n:Doc{id:'n'}) RETURN n.copy", rejectedTarget: [][]interface{}{{int64(0)}}, refreshedTarget: [][]interface{}{{int64(0)}}, staleTarget: [][]interface{}{{int64(99)}},
				observePeer: "MATCH(n:Doc{id:'n'}) RETURN n.limit", peerState: [][]interface{}{{int64(20)}}, checkRetry: true, retryTarget: [][]interface{}{{tc.retryCopy}},
			})
		})
	}
}

// A CASE can return a native entity while retaining an independent scalar
// decision from the same entity. The selected image's refresh must retain it.
func TestMutationSourceFrozenNativeSelectionKeepsItsControlRead(t *testing.T) {
	runBoundaryMutationFormCase(t, boundaryMutationFormCase{
		name: "case_native", seed: []string{"CREATE(:Doc{id:'n',x:10,limit:0,copy:0}),(:Doc{id:'other',x:10,copy:0})"},
		snapshot: "MATCH(n:Doc{id:'n'}) RETURN n.limit", snapshotRows: [][]interface{}{{int64(0)}},
		peer:          "MATCH(n:Doc{id:'n'}) SET n.limit=20",
		staleWrite:    "MATCH(n:Doc{id:'n'}),(m:Doc{id:'other'}) WITH CASE WHEN n.limit=0 THEN n ELSE m END AS picked WHERE picked.x=10 SET picked.copy=99",
		observeTarget: "MATCH(n:Doc{id:'n'}) RETURN n.copy", rejectedTarget: [][]interface{}{{int64(0)}}, refreshedTarget: [][]interface{}{{int64(0)}}, staleTarget: [][]interface{}{{int64(99)}},
		observePeer: "MATCH(n:Doc{id:'n'}) RETURN n.limit", peerState: [][]interface{}{{int64(20)}}, checkRetry: true, retryTarget: [][]interface{}{{int64(0)}},
	})
}
