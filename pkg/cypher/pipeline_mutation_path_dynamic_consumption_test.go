package cypher

import "testing"

// Path lineage must follow the canonical value evaluator. A literal-only
// nodes(p)[0] reader would leave normal dynamic indices/head() overbroad.
func TestMutationSourcePathDynamicSelectionKeepsOnlyConsumedMember(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name: "dynamic_index_ignores_unconsumed_edge", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:        boundaryPeerSetsRelX,
			staleWrite:  "UNWIND [0] AS i MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH nodes(p)[i].copy AS v MERGE (c:OvC {id:'n'}) ON CREATE SET c.copy=v",
			allowCommit: true, observeTarget: boundaryObserveOvCCopy, refreshedTarget: [][]interface{}{{int64(-1)}},
			observePeer: boundaryObserveRelX, peerState: [][]interface{}{{int64(1)}},
		},
		{
			name: "head_ignores_unconsumed_second_edge", seed: boundaryPathSeed,
			snapshot: missingFormSnapshot, snapshotRows: [][]interface{}{{int64(0)}},
			peer:           "MATCH ()-[r:NEXT]->() SET r.x=1",
			staleWrite:     "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH head(relationships(p)).x AS v MERGE (c:OvC {id:'n'}) ON CREATE SET c.copy=v",
			rejectedTarget: [][]interface{}{}, observeTarget: boundaryObserveOvCCopy, refreshedTarget: [][]interface{}{{int64(0)}},
			observePeer: "MATCH ()-[r:NEXT]->() RETURN r.x", peerState: [][]interface{}{{int64(1)}},
		},
	})
}
