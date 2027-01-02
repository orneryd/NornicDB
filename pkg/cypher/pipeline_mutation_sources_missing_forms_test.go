package cypher

import (
	"context"
	"reflect"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-1039 remaining 13 mutation-source forms.
//
// Each case pins the writer's snapshot with an unrelated read, commits a peer
// change to the mutation's source (a property, a removed label, or a
// relationship property), and then runs the stale mutation. The writer must
// either reject retryably or commit a correctly refreshed result; a commit
// that stores the stale result fails the case. The peer commit and all
// unrelated read-only or literal mutations remain valid.

var missingMutationFormSeed = []string{
	"CREATE (:OvN:Free {id:'n', x:0}), (:OvM {id:'n', copy:-1}), (:OvT {id:'n'}), (:OvU {id:'unrelated', v:0})",
	"MATCH (m:OvM {id:'n'}), (t:OvT {id:'n'}) CREATE (m)-[:HAS {x:0}]->(t)",
}

const (
	missingFormSnapshot        = "MATCH (u:OvU {id:'unrelated'}) RETURN u.v"
	missingFormPeerSetsX       = "MATCH (n:OvN {id:'n'}) SET n.x = 1"
	missingFormPeerSetsRelX    = "MATCH (:OvM {id:'n'})-[r:HAS]->(:OvT {id:'n'}) SET r.x = 1"
	missingFormObserveNodeX    = "MATCH (n:OvN {id:'n'}) RETURN n.x"
	missingFormObserveRelX     = "MATCH (:OvM {id:'n'})-[r:HAS]->(:OvT {id:'n'}) RETURN r.x"
	missingFormObserveOvCCount = "MATCH (c:OvC) RETURN count(c)"
)

type missingMutationSourceFormCase struct {
	name string
	// peer commits the change to the mutation's source after the snapshot.
	peer string
	// staleWrite is the reported statement that used the stale source image.
	staleWrite string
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
}

func mutationFormRowsMatch(expected, actual [][]interface{}) bool {
	if len(expected) == 0 && len(actual) == 0 {
		return true
	}
	return reflect.DeepEqual(expected, actual)
}

func requireMutationFormRows(t *testing.T, expected, actual [][]interface{}, msg string) {
	t.Helper()
	if mutationFormRowsMatch(expected, actual) {
		return
	}
	require.Equal(t, expected, actual, msg)
}

func runMissingMutationSourceFormCase(t *testing.T, tc missingMutationSourceFormCase) {
	t.Helper()
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	for _, statement := range missingMutationFormSeed {
		_, err := setup.Execute(ctx, statement, nil)
		require.NoError(t, err, statement)
	}

	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	observed, err := writer.Execute(ctx, missingFormSnapshot, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows, "the writer pins its snapshot with an unrelated read")

	_, err = setup.Execute(ctx, tc.peer, nil)
	require.NoError(t, err, "the peer commit must succeed")

	_, setErr := writer.Execute(ctx, tc.staleWrite, nil)
	rejected := false
	if setErr != nil {
		require.ErrorIs(t, setErr, storage.ErrConflict, "a stale mutation must reject retryably")
		rejected = true
		_, rollbackErr := writer.Execute(ctx, "ROLLBACK", nil)
		require.NoError(t, rollbackErr, "ROLLBACK must succeed for a transaction whose statement failed")
	} else {
		_, commitErr := writer.Execute(ctx, "COMMIT", nil)
		if commitErr != nil {
			require.ErrorIs(t, commitErr, storage.ErrConflict, "a stale mutation must reject retryably at COMMIT")
			rejected = true
			// A rejected COMMIT has already rolled back and retired the transaction.
			_, _ = writer.Execute(ctx, "ROLLBACK", nil)
		}
	}

	target, err := setup.Execute(ctx, tc.observeTarget, nil)
	require.NoError(t, err)
	if len(tc.staleTarget) != 0 && mutationFormRowsMatch(tc.staleTarget, target.Rows) {
		t.Fatalf("the stale mutation committed and stored the stale result: %v", target.Rows)
	}
	if rejected {
		requireMutationFormRows(t, tc.rejectedTarget, target.Rows, "a rejected stale mutation must leave the target unchanged")
	} else {
		requireMutationFormRows(t, tc.refreshedTarget, target.Rows, "a committed mutation must apply the refreshed state, not the stale result")
	}

	peerState, err := setup.Execute(ctx, tc.observePeer, nil)
	require.NoError(t, err)
	require.Equal(t, tc.peerState, peerState.Rows, "the peer's committed change must remain intact")
}

func missingMutationSourceFormCases() []missingMutationSourceFormCase {
	return []missingMutationSourceFormCase{
		{
			name:            "pattern_property_create_node",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n {id:'n', x:0}) CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "pattern_property_merge",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n {id:'n', x:0}) MERGE (c:OvC {id:'n'}) ON CREATE SET c.copy = 0",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "pattern_property_create_relationship",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n {id:'n', x:0}), (t:OvT {id:'n'}) CREATE (n)-[:BOOKED]->(t)",
			observeTarget:   "MATCH ()-[r:BOOKED]->() RETURN count(r)",
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "pattern_relationship_property_create",
			peer:            missingFormPeerSetsRelX,
			staleWrite:      "MATCH ()-[r:HAS {x:0}]->() CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveRelX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "removed_label_create",
			peer:            "MATCH (n:OvN:Free {id:'n'}) REMOVE n:Free",
			staleWrite:      "MATCH (n:Free {id:'n'}) CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     "MATCH (n:Free {id:'n'}) RETURN count(n)",
			peerState:       [][]interface{}{{int64(0)}},
		},
		{
			name:            "unwind_case_list_create",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n:OvN {id:'n'}) UNWIND CASE WHEN n.x = 0 THEN [1] ELSE [] END AS i CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "exists_inner_local_variable_create",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n:OvN {id:'n'}) WHERE EXISTS { MATCH (k {id:'n'}) WHERE k.x = 0 } CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "with_exists_scalar_create",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n:OvN {id:'n'}) WITH EXISTS { MATCH (k {id:'n'}) WHERE k.x = 0 } AS free WHERE free CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "count_inner_set",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (m:OvM {id:'n'}) WHERE COUNT { MATCH (k {id:'n'}) WHERE k.x = 0 } > 0 SET m.copy = 0",
			observeTarget:   "MATCH (m:OvM {id:'n'}) RETURN m.copy",
			rejectedTarget:  [][]interface{}{{int64(-1)}},
			refreshedTarget: [][]interface{}{{int64(-1)}},
			staleTarget:     [][]interface{}{{int64(0)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "call_import_where_create",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n:OvN {id:'n'}) CALL (n) { WITH n WHERE n.x = 0 RETURN 1 AS ok } CREATE (:OvC {id:'n', copy:0})",
			observeTarget:   missingFormObserveOvCCount,
			rejectedTarget:  [][]interface{}{{int64(0)}},
			refreshedTarget: [][]interface{}{{int64(0)}},
			staleTarget:     [][]interface{}{{int64(1)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "call_import_value_set",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) CALL (n) { RETURN n.x AS v } SET m.copy = v",
			observeTarget:   "MATCH (m:OvM {id:'n'}) RETURN m.copy",
			rejectedTarget:  [][]interface{}{{int64(-1)}},
			refreshedTarget: [][]interface{}{{int64(1)}},
			staleTarget:     [][]interface{}{{int64(0)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "path_node_extraction_create",
			peer:            missingFormPeerSetsX,
			staleWrite:      "MATCH p = (n:OvN {id:'n'}) WITH nodes(p)[0].x AS v CREATE (:OvC {id:'n', copy: v})",
			observeTarget:   "MATCH (c:OvC) RETURN c.copy",
			rejectedTarget:  [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}},
			staleTarget:     [][]interface{}{{int64(0)}},
			observePeer:     missingFormObserveNodeX,
			peerState:       [][]interface{}{{int64(1)}},
		},
		{
			name:            "path_relationship_extraction_create",
			peer:            missingFormPeerSetsRelX,
			staleWrite:      "MATCH p = ()-[:HAS]->() WITH relationships(p)[0].x AS v CREATE (:OvC {id:'n', copy: v})",
			observeTarget:   "MATCH (c:OvC) RETURN c.copy",
			rejectedTarget:  [][]interface{}{},
			refreshedTarget: [][]interface{}{{int64(1)}},
			staleTarget:     [][]interface{}{{int64(0)}},
			observePeer:     missingFormObserveRelX,
			peerState:       [][]interface{}{{int64(1)}},
		},
	}
}

// TestStaleMutationSourceMissingFormsCoverage covers all 13 remaining
// mutation-source forms from the N152-1039 report.
func TestStaleMutationSourceMissingFormsCoverage(t *testing.T) {
	cases := missingMutationSourceFormCases()
	require.Len(t, cases, 13, "the report has exactly 13 missing mutation-source forms")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runMissingMutationSourceFormCase(t, tc)
		})
	}
}

// TestMissingMutationSourceFormControls preserves behavior that the canonical
// mutation-source pipeline must not change: read-only transactions keep their
// snapshot and commit without being serialized against a peer, and literal or
// unrelated mutations are unaffected by a peer change to another source.
func TestMissingMutationSourceFormControls(t *testing.T) {
	ctx := context.Background()

	t.Run("no_write_transaction_commits", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		for _, statement := range missingMutationFormSeed {
			_, err := setup.Execute(ctx, statement, nil)
			require.NoError(t, err, statement)
		}
		writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
		observed, err := writer.Execute(ctx, missingFormSnapshot, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)

		_, err = setup.Execute(ctx, missingFormPeerSetsX, nil)
		require.NoError(t, err)
		_, err = writer.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "a transaction that wrote nothing must not conflict with a peer commit")

		peerState, err := setup.Execute(ctx, missingFormObserveNodeX, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(1)}}, peerState.Rows)
	})

	t.Run("read_only_snapshot_isolation_does_not_serialize", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		for _, statement := range missingMutationFormSeed {
			_, err := setup.Execute(ctx, statement, nil)
			require.NoError(t, err, statement)
		}
		reader := beginTransactionForStaleWriteTest(t, ctx, store, "reader")
		observed, err := reader.Execute(ctx, missingFormSnapshot, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)

		_, err = setup.Execute(ctx, missingFormPeerSetsX, nil)
		require.NoError(t, err)

		pinned, err := reader.Execute(ctx, missingFormObserveNodeX, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, pinned.Rows, "a read-only transaction keeps its pinned snapshot")
		patternPinned, err := reader.Execute(ctx, "MATCH (n {id:'n', x:0}) RETURN count(n)", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(1)}}, patternPinned.Rows, "a read-only pattern retains its snapshot")

		otherReader := beginTransactionForStaleWriteTest(t, ctx, store, "other_reader")
		current, err := otherReader.Execute(ctx, missingFormObserveNodeX, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(1)}}, current.Rows)

		_, err = reader.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "a read-only transaction must commit without conflicting with a peer commit")
		_, err = otherReader.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "concurrent read-only transactions must not be serialized")
	})

	t.Run("literal_and_unrelated_mutation_commit", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		for _, statement := range missingMutationFormSeed {
			_, err := setup.Execute(ctx, statement, nil)
			require.NoError(t, err, statement)
		}
		writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
		observed, err := writer.Execute(ctx, missingFormSnapshot, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)

		_, err = setup.Execute(ctx, missingFormPeerSetsX, nil)
		require.NoError(t, err)

		_, err = writer.Execute(ctx, "MATCH (m:OvM {id:'n'}) SET m.copy = 99", nil)
		require.NoError(t, err)
		_, err = writer.Execute(ctx, "CREATE (:OvC {id:'lit', copy:7})", nil)
		require.NoError(t, err)
		_, err = writer.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "literal and unrelated mutations must not conflict with an unrelated peer change")

		target, err := setup.Execute(ctx, "MATCH (m:OvM {id:'n'}), (c:OvC {id:'lit'}) RETURN m.copy, c.copy", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(99), int64(7)}}, target.Rows)
		peerState, err := setup.Execute(ctx, missingFormObserveNodeX, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(1)}}, peerState.Rows)
	})
}

// TestMissingMutationSourceFormConflictRollbackAndCleanRetry verifies that a
// retryable rejection leaves no stale result and no retained lock, and that a
// fresh transaction applies the current state cleanly.
func TestMissingMutationSourceFormConflictRollbackAndCleanRetry(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name           string
		peer           string
		staleWrite     string
		observeTarget  string
		staleTarget    [][]interface{}
		rejectedTarget [][]interface{}
		retriedTarget  [][]interface{}
	}{
		{
			name:           "admission_pattern_property_create",
			peer:           missingFormPeerSetsX,
			staleWrite:     "MATCH (n {id:'n', x:0}) CREATE (:OvC {id:'n', copy:0})",
			observeTarget:  missingFormObserveOvCCount,
			staleTarget:    [][]interface{}{{int64(1)}},
			rejectedTarget: [][]interface{}{{int64(0)}},
			retriedTarget:  [][]interface{}{{int64(0)}},
		},
		{
			name:           "value_call_import_set",
			peer:           missingFormPeerSetsX,
			staleWrite:     "MATCH (n:OvN {id:'n'}), (m:OvM {id:'n'}) CALL (n) { RETURN n.x AS v } SET m.copy = v",
			observeTarget:  "MATCH (m:OvM {id:'n'}) RETURN m.copy",
			staleTarget:    [][]interface{}{{int64(0)}},
			rejectedTarget: [][]interface{}{{int64(-1)}},
			retriedTarget:  [][]interface{}{{int64(1)}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			for _, statement := range missingMutationFormSeed {
				_, err := setup.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
			}

			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			observed, err := writer.Execute(ctx, missingFormSnapshot, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)

			_, err = setup.Execute(ctx, tc.peer, nil)
			require.NoError(t, err)

			_, setErr := writer.Execute(ctx, tc.staleWrite, nil)
			rejected := false
			if setErr != nil {
				require.ErrorIs(t, setErr, storage.ErrConflict)
				rejected = true
				_, err = writer.Execute(ctx, "ROLLBACK", nil)
				require.NoError(t, err)
			} else {
				_, commitErr := writer.Execute(ctx, "COMMIT", nil)
				if commitErr != nil {
					require.ErrorIs(t, commitErr, storage.ErrConflict)
					rejected = true
					_, _ = writer.Execute(ctx, "ROLLBACK", nil)
				}
			}

			target, err := setup.Execute(ctx, tc.observeTarget, nil)
			require.NoError(t, err)
			if mutationFormRowsMatch(tc.staleTarget, target.Rows) {
				t.Fatalf("the stale mutation committed and stored the stale result: %v", target.Rows)
			}
			if rejected {
				requireMutationFormRows(t, tc.rejectedTarget, target.Rows, "the rejected mutation must leave the target unchanged")
			} else {
				requireMutationFormRows(t, tc.retriedTarget, target.Rows, "a refreshed mutation must not keep the stale result")
			}

			retry := beginTransactionForStaleWriteTest(t, ctx, store, "retry")
			_, err = retry.Execute(ctx, tc.staleWrite, nil)
			require.NoError(t, err, "a clean retry must not inherit the rejected statement's conflict")
			_, err = retry.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "a clean retry must commit against the current state")
			retried, err := setup.Execute(ctx, tc.observeTarget, nil)
			require.NoError(t, err)
			require.Equal(t, tc.retriedTarget, retried.Rows, "a clean retry must apply the current state, not the stale result")

			other := beginTransactionForStaleWriteTest(t, ctx, store, "other")
			_, err = other.Execute(ctx, "MATCH (m:OvM {id:'n'}) SET m.after = 7", nil)
			require.NoError(t, err)
			_, err = other.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "a conflict must not retain target locks against an unrelated writer")
			after, err := setup.Execute(ctx, "MATCH (m:OvM {id:'n'}) RETURN m.after", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(7)}}, after.Rows)
		})
	}
}

func TestBatchedEdgeCreateDoesNotUseAnObsoleteEndpointKey(t *testing.T) {
	ctx := t.Context()
	store, peer := newMergeRaceStore(t)
	for _, statement := range []string{
		"CREATE INDEX left_key FOR (n:BatchLeft) ON (n.key)",
		"CREATE INDEX right_key FOR (n:BatchRight) ON (n.key)",
		"CREATE (:BatchLeft {key: 1, tag: 'left'}), (:BatchRight {key: 2, tag: 'right'})",
	} {
		_, err := peer.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	writer := beginTransactionForStaleWriteTest(t, ctx, store, "batched writer")
	first, err := writer.Execute(ctx, "MATCH (b:BatchRight) RETURN b.key", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2)}}, first.Rows)
	_, err = peer.Execute(ctx, "MATCH (b:BatchRight) SET b.key=3", nil)
	require.NoError(t, err)

	const create = "UNWIND $rows AS row MATCH (a:BatchLeft {key:row.a}) MATCH (b:BatchRight {key:row.b}) CREATE (a)-[:BATCH_LINK {position:row.position}]->(b)"
	rows := func(right int64) map[string]any {
		return map[string]any{"rows": []any{map[string]any{"a": int64(1), "b": right, "position": int64(4)}}}
	}
	_, err = writer.Execute(ctx, create, rows(2))
	if err == nil {
		_, err = writer.Execute(ctx, "COMMIT", nil)
	}
	if err != nil {
		require.ErrorIs(t, err, storage.ErrConflict)
		_, _ = writer.Execute(ctx, "ROLLBACK", nil)
	}
	const inspect = "MATCH (a:BatchLeft)-[r:BATCH_LINK]->(b:BatchRight) RETURN a.tag, r.position, b.key, b.tag"
	before, err := peer.Execute(ctx, inspect, nil)
	require.NoError(t, err)
	require.Empty(t, before.Rows)
	_, err = peer.Execute(ctx, create, rows(3))
	require.NoError(t, err)
	require.True(t, peer.LastHotPathTrace().UnwindMultiMatchCreateBatch)
	after, err := peer.Execute(ctx, inspect, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"left", int64(4), int64(3), "right"}}, after.Rows)
}
