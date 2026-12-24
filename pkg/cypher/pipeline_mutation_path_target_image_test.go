package cypher

import "testing"

// Refreshing a write target must not certify an older image of the same entity
// still held by a path. The consumed receiver, rather than its ID alone, decides
// whether a property read is current.
func TestMutationSourcePathReceiverIsNotCertifiedByAnotherLockedImage(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name: "node_receiver", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:          boundaryPeerSetsACopy,
			staleWrite:    "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) SET a.saved=nodes(p)[0].copy",
			observeTarget: "MATCH (a:OvM {id:'n'}) RETURN a.saved", rejectedTarget: [][]interface{}{{nil}},
			refreshedTarget: [][]interface{}{{int64(1)}}, staleTarget: [][]interface{}{{int64(-1)}},
			observePeer: boundaryObserveACopy, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(1)}},
		},
		{
			name: "edge_receiver", seed: boundaryPathSeed,
			snapshot: "MATCH ()-[r:HAS]->() RETURN r.x", snapshotRows: [][]interface{}{{int64(0)}},
			peer:          boundaryPeerSetsRelX,
			staleWrite:    "MATCH p=(a)-[r:HAS]->(b)-[:NEXT]->(z) SET r.saved=relationships(p)[0].x",
			observeTarget: "MATCH ()-[r:HAS]->() RETURN r.saved", rejectedTarget: [][]interface{}{{nil}},
			refreshedTarget: [][]interface{}{{int64(1)}}, staleTarget: [][]interface{}{{int64(0)}},
			observePeer: boundaryObserveRelX, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(1)}},
		},
	})
}
