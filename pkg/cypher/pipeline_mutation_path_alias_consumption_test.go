package cypher

import "testing"

// Carrying a path's member list through WITH must not turn selection of one
// member into a dependency on every member. These are ordinary existing list
// values; runtime consumption is independent of how the list was spelled.
func TestMutationSourceAliasedPathListKeepsOnlyConsumedMember(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name: "node_list_selected_member_changes", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:          boundaryPeerSetsACopy,
			staleWrite:    "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH nodes(p) AS members WITH head(members).copy AS v CREATE (:OvC {copy:v})",
			observeTarget: boundaryObserveOvCCopy, rejectedTarget: [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}}, staleTarget: [][]interface{}{{int64(-1)}},
			observePeer: boundaryObserveACopy, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(1)}},
		},
		{
			name: "node_list_unconsumed_member_changes", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:        boundaryPeerSetsBY,
			staleWrite:  "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH nodes(p) AS members WITH head(members).copy AS v CREATE (:OvC {copy:v})",
			allowCommit: true, observeTarget: boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(-1)}}, observePeer: boundaryObserveBY, peerState: [][]interface{}{{int64(1)}},
		},
		{
			name: "edge_list_unconsumed_member_changes", seed: boundaryPathSeed,
			snapshot: "MATCH ()-[r:HAS]->() RETURN r.x", snapshotRows: [][]interface{}{{int64(0)}},
			peer:           boundaryPeerSetsNextX,
			staleWrite:     "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH relationships(p) AS members WITH members[0].x AS v CREATE (:OvC {copy:v})",
			rejectedTarget: [][]interface{}{}, observeTarget: boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(0)}}, observePeer: boundaryObserveNextX, peerState: [][]interface{}{{int64(1)}},
		},
	})
}
