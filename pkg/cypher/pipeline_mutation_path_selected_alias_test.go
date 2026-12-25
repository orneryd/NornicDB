package cypher

import "testing"

// A selected path member keeps its consumed identity through an entity alias,
// and list-held older images stay subject to the write-locked current-image
// proof. These controls exercise the same canonical observation owner as the
// aliased path-list controls, without a path-specific selection parser.
func TestMutationSourceSelectedEntityAliasKeepsConsumedMember(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name: "node_selected_alias_member_changes", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:          boundaryPeerSetsACopy,
			staleWrite:    "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH nodes(p) AS members WITH head(members) AS chosen WITH chosen.copy AS v CREATE (:OvC {copy:v})",
			observeTarget: boundaryObserveOvCCopy, rejectedTarget: [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}}, staleTarget: [][]interface{}{{int64(-1)}},
			observePeer: boundaryObserveACopy, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(1)}},
		},
		{
			name: "node_selected_alias_unconsumed_member_changes", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:        boundaryPeerSetsBY,
			staleWrite:  "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH nodes(p) AS members WITH head(members) AS chosen WITH chosen.copy AS v CREATE (:OvC {copy:v})",
			allowCommit: true, observeTarget: boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(-1)}}, observePeer: boundaryObserveBY, peerState: [][]interface{}{{int64(1)}},
		},
		{
			name: "edge_selected_alias_member_changes", seed: boundaryPathSeed,
			snapshot: "MATCH ()-[r:HAS]->() RETURN r.x", snapshotRows: [][]interface{}{{int64(0)}},
			peer:          boundaryPeerSetsRelX,
			staleWrite:    "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH relationships(p) AS members WITH members[0] AS chosen WITH chosen.x AS v CREATE (:OvC {copy:v})",
			observeTarget: boundaryObserveOvCCopy, rejectedTarget: [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}}, staleTarget: [][]interface{}{{int64(0)}},
			observePeer: boundaryObserveRelX, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(1)}},
		},
		{
			name: "edge_selected_alias_unconsumed_member_changes", seed: boundaryPathSeed,
			snapshot: "MATCH ()-[r:HAS]->() RETURN r.x", snapshotRows: [][]interface{}{{int64(0)}},
			peer:           boundaryPeerSetsNextX,
			staleWrite:     "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH relationships(p) AS members WITH members[0] AS chosen WITH chosen.x AS v CREATE (:OvC {copy:v})",
			rejectedTarget: [][]interface{}{}, observeTarget: boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(0)}}, observePeer: boundaryObserveNextX, peerState: [][]interface{}{{int64(1)}},
		},
		{
			name: "aliased_path_list_keeps_scalar_dependency", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:          "MATCH (b:OvT {id:'n'}) SET b.y = 1",
			staleWrite:    "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH nodes(p) AS members, b.y AS scalar WITH head(members).copy + coalesce(scalar, 0) AS v CREATE (:OvC {copy:v})",
			observeTarget: boundaryObserveOvCCopy, rejectedTarget: [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(0)}}, staleTarget: [][]interface{}{{int64(-1)}},
			observePeer: boundaryObserveBY, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(0)}},
		},
	})
}

func TestMutationSourceAliasedListReceiverIsNotCertifiedByAnotherLockedImage(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name: "node_alias_list_receiver", seed: boundaryPathSeed,
			snapshot: "MATCH (a:OvM {id:'n'}) RETURN a.copy", snapshotRows: [][]interface{}{{int64(-1)}},
			peer:          boundaryPeerSetsACopy,
			staleWrite:    "MATCH p=(a)-[:HAS]->(b)-[:NEXT]->(z) WITH a, nodes(p) AS members SET a.saved=members[0].copy",
			observeTarget: "MATCH (a:OvM {id:'n'}) RETURN a.saved", rejectedTarget: [][]interface{}{{nil}},
			refreshedTarget: [][]interface{}{{int64(1)}}, staleTarget: [][]interface{}{{int64(-1)}},
			observePeer: boundaryObserveACopy, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(1)}},
		},
		{
			name: "edge_alias_list_receiver", seed: boundaryPathSeed,
			snapshot: "MATCH ()-[r:HAS]->() RETURN r.x", snapshotRows: [][]interface{}{{int64(0)}},
			peer:          boundaryPeerSetsRelX,
			staleWrite:    "MATCH p=(a)-[r:HAS]->(b)-[:NEXT]->(z) WITH r, relationships(p) AS members SET r.saved=members[0].x",
			observeTarget: "MATCH ()-[r:HAS]->() RETURN r.saved", rejectedTarget: [][]interface{}{{nil}},
			refreshedTarget: [][]interface{}{{int64(1)}}, staleTarget: [][]interface{}{{int64(0)}},
			observePeer: boundaryObserveRelX, peerState: [][]interface{}{{int64(1)}},
			checkRetry: true, retryTarget: [][]interface{}{{int64(1)}},
		},
	})
}
