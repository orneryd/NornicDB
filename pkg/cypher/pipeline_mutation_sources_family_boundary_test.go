package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-1039 adjacent family-boundary mutation-source regressions.
//
// These cases extend the 13-form regression with the surrounding semantic
// boundaries of the same mutation-source contract, so a correction cannot stop
// at the 13 spellings:
//
//   - anonymous node-pattern property/label admission that admits a CREATE;
//   - NOT EXISTS and COUNT = 0 decisions over an existing local candidate
//     matched by its stable id, where the inner WHERE is false at snapshot 0;
//   - CALL-returned sources re-aliased through WITH and discarded unused
//     returned scalars that must not create a conflict when the mutation's own
//     values and predicates do not read them (unlabelled MATCH avoids coarse
//     pattern admission);
//   - path-selected first node/edge property consumption that guards only the
//     consumed path member, not another path member with no mutable condition.
//
// Each stale case accepts either a retryable conflict followed by ROLLBACK and
// a clean retry, or a correctly refreshed commit; a commit that stores the
// stale result fails. Negative controls assert the mutation commits without a
// conflict. Phantom/range-serializability requirements are out of scope: every
// guarded candidate already exists and is matched by a stable id/property.
// The shared seed, snapshot and observation constants live with the existing
// mutation-source fixtures; this file adds only the boundary families.

const (
	boundaryPeerRemovesNodeX = "MATCH (n:OvN {id:'n'}) REMOVE n.x"
	boundaryObserveNodeXNull = "MATCH (n:OvN {id:'n'}) WHERE n.x IS NULL RETURN count(n)"
	boundaryPeerRemovesFree  = "MATCH (n:OvN:Free {id:'n'}) REMOVE n:Free"
	boundaryObserveFreeCount = "MATCH (n:Free {id:'n'}) RETURN count(n)"
	boundaryPeerSetsBY       = "MATCH (b:OvT {id:'n'}) SET b.y = 1"
	boundaryObserveBY        = "MATCH (b:OvT {id:'n'}) RETURN b.y"
	boundaryPeerSetsACopy    = "MATCH (a:OvM {id:'n'}) SET a.copy = 1"
	boundaryObserveACopy     = "MATCH (a:OvM {id:'n'}) RETURN a.copy"
	boundaryPeerSetsNextX    = "MATCH (:OvT {id:'n'})-[r:NEXT]->(:OvU {id:'unrelated'}) SET r.x = 1"
	boundaryObserveNextX     = "MATCH (:OvT {id:'n'})-[r:NEXT]->(:OvU {id:'unrelated'}) RETURN r.x"
	boundaryCallAliasSnap    = "MATCH (n:OvN {id:'n'}) RETURN n.x"
	boundarySnapshotNodeX    = missingFormSnapshot
	boundaryObserveNodeX     = missingFormObserveNodeX
	boundaryPeerSetsNodeX    = missingFormPeerSetsX
	boundaryObserveOvCCount  = missingFormObserveOvCCount
	boundaryObserveOvCCopy   = "MATCH (c:OvC) RETURN c.copy"
	boundaryObserveRelX      = missingFormObserveRelX
	boundaryPeerSetsRelX     = missingFormPeerSetsRelX
)

var boundaryCallAliasSeed = []string{
	"CREATE (:OvN {id:'n', x:0})",
}

var boundaryPathSeed = []string{
	missingMutationFormSeed[0],
	missingMutationFormSeed[1],
	"MATCH (b:OvT {id:'n'}), (z:OvU {id:'unrelated'}) CREATE (b)-[:NEXT {x:0}]->(z)",
}

type boundaryMutationFormCase struct {
	name string
	seed []string
	// snapshot pins the writer's pre-commit image.
	snapshot     string
	snapshotRows [][]interface{}
	// peer commits the change to the mutation's source after the snapshot.
	peer string
	// staleWrite is the mutation under test.
	staleWrite string
	// allowCommit marks a negative control that must commit without conflict.
	allowCommit bool
	// observeTarget reads the mutation target's committed state.
	observeTarget string
	// rejectedTarget is the target state after retryable rejection.
	rejectedTarget [][]interface{}
	// refreshedTarget is the target state after a correctly refreshed commit.
	refreshedTarget [][]interface{}
	// staleTarget is the wrong state stored when the stale mutation commits.
	staleTarget [][]interface{}
	observePeer string
	peerState   [][]interface{}
	// checkRetry runs staleWrite in a fresh transaction after the first
	// attempt and checks the resulting target state.
	checkRetry  bool
	retryTarget [][]interface{}
}

func runBoundaryMutationFormCase(t *testing.T, tc boundaryMutationFormCase) {
	t.Helper()
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	seed := tc.seed
	if seed == nil {
		seed = missingMutationFormSeed
	}
	for _, statement := range seed {
		_, err := setup.Execute(ctx, statement, nil)
		require.NoError(t, err, statement)
	}

	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	observed, err := writer.Execute(ctx, tc.snapshot, nil)
	require.NoError(t, err)
	requireMutationFormRows(t, tc.snapshotRows, observed.Rows, "the writer pins its pre-commit snapshot")

	_, err = setup.Execute(ctx, tc.peer, nil)
	require.NoError(t, err, "the peer commit must succeed")

	_, writeErr := writer.Execute(ctx, tc.staleWrite, nil)
	rejected := false
	if writeErr != nil {
		require.ErrorIs(t, writeErr, storage.ErrConflict, "a stale mutation must reject retryably")
		rejected = true
		if !tc.allowCommit {
			_, rollbackErr := writer.Execute(ctx, "ROLLBACK", nil)
			require.NoError(t, rollbackErr, "ROLLBACK must succeed for a transaction whose statement failed")
		}
	} else {
		_, commitErr := writer.Execute(ctx, "COMMIT", nil)
		if commitErr != nil {
			require.False(t, tc.allowCommit, "an allowed mutation must commit without conflict")
			require.ErrorIs(t, commitErr, storage.ErrConflict, "a stale mutation must reject retryably at COMMIT")
			rejected = true
			// A rejected COMMIT has already rolled back and retired the transaction.
			_, _ = writer.Execute(ctx, "ROLLBACK", nil)
		}
	}
	require.False(t, tc.allowCommit && rejected, "the mutation must commit without conflict")

	target, err := setup.Execute(ctx, tc.observeTarget, nil)
	require.NoError(t, err)
	if len(tc.staleTarget) != 0 && mutationFormRowsMatch(tc.staleTarget, target.Rows) {
		t.Fatalf("the stale mutation committed and stored the stale result: %v", target.Rows)
	}
	if tc.allowCommit || !rejected {
		requireMutationFormRows(t, tc.refreshedTarget, target.Rows, "a committed mutation must apply the refreshed state, not the stale result")
	} else {
		requireMutationFormRows(t, tc.rejectedTarget, target.Rows, "a rejected stale mutation must leave the target unchanged")
	}

	if tc.observePeer != "" {
		peerState, err := setup.Execute(ctx, tc.observePeer, nil)
		require.NoError(t, err)
		requireMutationFormRows(t, tc.peerState, peerState.Rows, "the peer's committed change must remain intact")
	}

	if tc.checkRetry {
		retry := beginTransactionForStaleWriteTest(t, ctx, store, "retry")
		_, err := retry.Execute(ctx, tc.staleWrite, nil)
		require.NoError(t, err, "a clean retry must not inherit the first attempt's conflict")
		_, err = retry.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "a clean retry must commit against the current state")
		retried, err := setup.Execute(ctx, tc.observeTarget, nil)
		require.NoError(t, err)
		requireMutationFormRows(t, tc.retryTarget, retried.Rows, "a clean retry must apply the current state, not the stale result")
	}
}

func runBoundaryMutationFormCases(t *testing.T, cases []boundaryMutationFormCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, tc)
		})
	}
}

// TestMutationSourceFamilyBoundaryAnonymousPattern covers anonymous node
// patterns whose mutable property or label admission decides a CREATE. With no
// binding variable, the pattern's own admission is the only stale source.
func TestMutationSourceFamilyBoundaryAnonymousPattern(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name:            "anonymous_property_changed",
			snapshot:        boundarySnapshotNodeX,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH ({id:'n', x:0}) CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
		{
			name:            "anonymous_property_removed",
			snapshot:        boundarySnapshotNodeX,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerRemovesNodeX,
			staleWrite:      "MATCH ({id:'n', x:0}) CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeXNull,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
		{
			name:            "anonymous_label_removed",
			snapshot:        "MATCH (n:Free {id:'n'}) RETURN count(n)",
			snapshotRows:    [][]interface{}{{int64(1)}},
			peer:            boundaryPeerRemovesFree,
			staleWrite:      "MATCH (:Free {id:'n'}) CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveFreeCount,
			peerState:       [][]interface{}{{int64(0)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
	})
}

// TestMutationSourceFamilyBoundaryNegativeDecisions covers NOT EXISTS and
// COUNT = 0 decisions over an existing local candidate k matched by its stable
// id. At snapshot 0 the inner WHERE k.x = 1 is false, so the old decision
// admits a CREATE; after a peer sets x = 1 the refreshed decision is false.
// The writer must reject retryably or refresh to no CREATE. The inner local
// candidate read is the failing case; the outer-bound variant documents the
// same decision shape where the outer MATCH already pins k. Only existing
// candidates are in scope, not phantom rows inserted later.
func TestMutationSourceFamilyBoundaryNegativeDecisions(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name:            "not_exists_inner_local_candidate",
			snapshot:        boundarySnapshotNodeX,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (m:OvM {id:'n'}) WHERE NOT EXISTS { MATCH (k:OvN {id:'n'}) WHERE k.x = 1 } CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
		{
			name:            "not_exists_outer_local_candidate",
			snapshot:        boundarySnapshotNodeX,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (k:OvN {id:'n'}) WHERE NOT EXISTS { MATCH (k) WHERE k.x = 1 } CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
		{
			name:            "count_zero_inner_local_candidate",
			snapshot:        boundarySnapshotNodeX,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (m:OvM {id:'n'}) WHERE COUNT { MATCH (k:OvN {id:'n'}) WHERE k.x = 1 } = 0 CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
		{
			name:            "count_zero_outer_local_candidate",
			snapshot:        boundarySnapshotNodeX,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (k:OvN {id:'n'}) WHERE COUNT { MATCH (k) WHERE k.x = 1 } = 0 CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
	})
}

// TestMutationSourceFamilyBoundaryCallAliases covers CALL column lineage
// through WITH aliases and discarded unused returned scalars on an unlabelled
// MATCH(n), which avoids coarse pattern admission. A mutation that neither
// derives its values from nor gates on the returned source/columns must commit
// after a peer value change; consuming the aliased returned scalar as a value
// or gate must reject or refresh instead of storing the stale decision.
func TestMutationSourceFamilyBoundaryCallAliases(t *testing.T) {
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name:            "call_node_source_aliased_discarded_commits",
			seed:            boundaryCallAliasSeed,
			snapshot:        boundaryCallAliasSnap,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (n) CALL (n) { RETURN n AS s } WITH s AS alias CREATE (:OvC {id:'n', copy:0})",
			allowCommit:     true,
			observeTarget:   boundaryObserveOvCCount,
			refreshedTarget: [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "call_returned_source_and_scalar_discarded_commits",
			seed:            boundaryCallAliasSeed,
			snapshot:        boundaryCallAliasSnap,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (n) CALL (n) { RETURN n AS s, n.x AS unused } WITH s AS alias, unused AS dropped CREATE (:OvC {id:'n', copy:0})",
			rejectedTarget:  [][]interface{}{{int64(0)}},
			observeTarget:   boundaryObserveOvCCount,
			refreshedTarget: [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "call_scalar_source_aliased_value_rejects",
			seed:            boundaryCallAliasSeed,
			snapshot:        boundaryCallAliasSnap,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (n) CALL (n) { RETURN n.x AS v } WITH v AS alias MERGE (c:OvC {id:'n'}) ON CREATE SET c.copy = alias",
			observeTarget:   boundaryObserveOvCCopy,
			rejectedTarget:  [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}},
			staleTarget:     [][]interface{}{{int64(0)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(1)}},
		},
		{
			name:            "call_scalar_source_aliased_where_rejects",
			seed:            boundaryCallAliasSeed,
			snapshot:        boundaryCallAliasSnap,
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNodeX,
			staleWrite:      "MATCH (n) CALL (n) { RETURN n.x AS v } WITH v AS alias WHERE alias = 0 CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   boundaryObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     boundaryObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
	})
}

// TestMutationSourceFamilyBoundaryPathConsumption covers path-selected first
// node/edge property consumption. A peer change to the consumed entity must
// reject retryably or refresh the value; a peer change to a different path
// member that the mutation does not consume and that carries no mutable
// pattern condition must still commit.
func TestMutationSourceFamilyBoundaryPathConsumption(t *testing.T) {
	const (
		nodePathWrite = "MATCH p = (a)-[:HAS]->(b)-[:NEXT]->(z) WITH nodes(p)[0].copy AS v MERGE (out:OvC {id:'n'}) ON CREATE SET out.copy = v"
		edgePathWrite = "MATCH p = (a)-[r:HAS]->(b)-[:NEXT]->(z) WITH relationships(p)[0].x AS v MERGE (out:OvC {id:'n'}) ON CREATE SET out.copy = v"
	)
	runBoundaryMutationFormCases(t, []boundaryMutationFormCase{
		{
			name:            "first_node_consumed_peer_changes_it",
			seed:            boundaryPathSeed,
			snapshot:        "MATCH (a:OvM {id:'n'}) RETURN a.copy",
			snapshotRows:    [][]interface{}{{int64(-1)}},
			peer:            boundaryPeerSetsACopy,
			staleWrite:      nodePathWrite,
			observeTarget:   boundaryObserveOvCCopy,
			rejectedTarget:  [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}},
			staleTarget:     [][]interface{}{{int64(-1)}},
			observePeer:     boundaryObserveACopy,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(1)}},
		},
		{
			name:            "first_edge_consumed_peer_changes_it",
			seed:            boundaryPathSeed,
			snapshot:        "MATCH ()-[r:HAS]->() RETURN r.x",
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsRelX,
			staleWrite:      edgePathWrite,
			observeTarget:   boundaryObserveOvCCopy,
			rejectedTarget:  [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}},
			staleTarget:     [][]interface{}{{int64(0)}},
			observePeer:     boundaryObserveRelX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(1)}},
		},
		{
			name:            "first_node_consumed_peer_changes_other_node",
			seed:            boundaryPathSeed,
			snapshot:        "MATCH (a:OvM {id:'n'}) RETURN a.copy",
			snapshotRows:    [][]interface{}{{int64(-1)}},
			peer:            boundaryPeerSetsBY,
			staleWrite:      nodePathWrite,
			allowCommit:     true,
			observeTarget:   boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(-1)}},
			observePeer:     boundaryObserveBY,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(-1)}},
		},
		{
			name:            "first_node_consumed_peer_changes_edge",
			seed:            boundaryPathSeed,
			snapshot:        "MATCH (a:OvM {id:'n'}) RETURN a.copy",
			snapshotRows:    [][]interface{}{{int64(-1)}},
			peer:            boundaryPeerSetsRelX,
			staleWrite:      nodePathWrite,
			allowCommit:     true,
			observeTarget:   boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(-1)}},
			observePeer:     boundaryObserveRelX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(-1)}},
		},
		{
			name:            "first_edge_consumed_peer_changes_other_node",
			seed:            boundaryPathSeed,
			snapshot:        "MATCH ()-[r:HAS]->() RETURN r.x",
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsBY,
			staleWrite:      edgePathWrite,
			allowCommit:     true,
			observeTarget:   boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(0)}},
			observePeer:     boundaryObserveBY,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
		{
			name:            "first_edge_consumed_peer_changes_first_node",
			seed:            boundaryPathSeed,
			snapshot:        "MATCH ()-[r:HAS]->() RETURN r.x",
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsACopy,
			staleWrite:      edgePathWrite,
			allowCommit:     true,
			observeTarget:   boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(0)}},
			observePeer:     boundaryObserveACopy,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
		{
			name:            "first_edge_consumed_peer_changes_second_edge",
			seed:            boundaryPathSeed,
			snapshot:        "MATCH ()-[r:HAS]->() RETURN r.x",
			snapshotRows:    [][]interface{}{{int64(0)}},
			peer:            boundaryPeerSetsNextX,
			staleWrite:      edgePathWrite,
			rejectedTarget:  [][]interface{}{},
			observeTarget:   boundaryObserveOvCCopy,
			refreshedTarget: [][]interface{}{{int64(0)}},
			observePeer:     boundaryObserveNextX,
			peerState:       [][]interface{}{{int64(1)}},
			checkRetry:      true,
			retryTarget:     [][]interface{}{{int64(0)}},
		},
	})
}

// TestMutationSourceFamilyBoundaryReadOnlyControls keeps the read-only
// snapshot property for the new admission forms: a reader observes its pinned
// image, commits without conflicting with a peer commit, and does not serialize
// another reader. These exercise the boundary forms without duplicating the
// older no-op counter/read-only control files.
func TestMutationSourceFamilyBoundaryReadOnlyControls(t *testing.T) {
	ctx := context.Background()
	forms := []struct {
		name   string
		query  string
		atZero [][]interface{}
		atOne  [][]interface{}
	}{
		{
			name:   "anonymous_pattern",
			query:  "MATCH ({id:'n', x:0}) RETURN count(*)",
			atZero: [][]interface{}{{int64(1)}},
			atOne:  [][]interface{}{{int64(0)}},
		},
		{
			name:   "not_exists_decision",
			query:  "MATCH (n:OvN {id:'n'}) WHERE NOT EXISTS { MATCH (k:OvN {id:'n'}) WHERE k.x = 1 } RETURN count(n)",
			atZero: [][]interface{}{{int64(1)}},
			atOne:  [][]interface{}{{int64(0)}},
		},
		{
			name:   "count_zero_decision",
			query:  "MATCH (n:OvN {id:'n'}) WHERE COUNT { MATCH (k:OvN {id:'n'}) WHERE k.x = 1 } = 0 RETURN count(n)",
			atZero: [][]interface{}{{int64(1)}},
			atOne:  [][]interface{}{{int64(0)}},
		},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			for _, statement := range missingMutationFormSeed {
				_, err := setup.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
			}
			reader := beginTransactionForStaleWriteTest(t, ctx, store, "reader")
			observed, err := reader.Execute(ctx, form.query, nil)
			require.NoError(t, err)
			require.Equal(t, form.atZero, observed.Rows)

			_, err = setup.Execute(ctx, boundaryPeerSetsNodeX, nil)
			require.NoError(t, err)

			pinned, err := reader.Execute(ctx, form.query, nil)
			require.NoError(t, err)
			require.Equal(t, form.atZero, pinned.Rows, "a read-only transaction keeps its pinned snapshot")

			other := beginTransactionForStaleWriteTest(t, ctx, store, "other_reader")
			current, err := other.Execute(ctx, form.query, nil)
			require.NoError(t, err)
			require.Equal(t, form.atOne, current.Rows)

			_, err = reader.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "a read-only transaction must commit without conflicting with a peer commit")
			_, err = other.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "concurrent read-only transactions must not be serialized")
		})
	}
}
