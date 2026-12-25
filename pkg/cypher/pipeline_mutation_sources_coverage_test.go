package cypher

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// N152-1039 / N152-1062 mutation-source coverage regressions.
//
// A transaction writes from its pinned snapshot. Every entity image that
// decided the mutation is a commit dependency: the properties a CREATE, MERGE
// or FOREACH pattern value derives from, and the WHERE/FILTER/FOREACH
// predicate that admitted the row to the mutation. A peer that commits a
// change to such a source after the writer's snapshot must make the writer
// fail retryably instead of silently committing a mutation derived from the
// stale image.
//
// The reproductions below are fail-first: before the fix, each stale mutation
// committed with no error and published the stale result.

// staleMutationSourceCase is one stale-mutation reproduction: the writer pins
// its snapshot, a peer commits a change to the source, then the writer runs
// the mutation and must be rejected, leaving the peer's commit and the target
// unchanged.
type staleMutationSourceCase struct {
	name string
	seed []string
	// snapshot is the read that pins the writer's pre-commit snapshot.
	snapshot string
	// expected is the pinned value the writer observed.
	expected [][]interface{}
	// peer is the peer's committed change to the mutation's source.
	peer string
	// staleWrite derives its value or its row admission from the stale source.
	staleWrite string
	// observe reports the state the rejected mutation must leave unchanged.
	observe   string
	preserved [][]interface{}
}

func runStaleMutationSourceCases(t *testing.T, cases []staleMutationSourceCase) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			for _, statement := range tc.seed {
				_, err := setup.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
			}

			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			observed, err := writer.Execute(ctx, tc.snapshot, nil)
			require.NoError(t, err)
			require.Equal(t, tc.expected, observed.Rows, "the writer pins its pre-commit snapshot")

			_, err = setup.Execute(ctx, tc.peer, nil)
			require.NoError(t, err)

			requireStaleSourceWriteRejected(t, ctx, setup, writer, tc.staleWrite, tc.observe)

			preserved, err := setup.Execute(ctx, tc.observe, nil)
			require.NoError(t, err)
			require.Equal(t, tc.preserved, preserved.Rows, "the rejected stale mutation must leave the peer commit and target intact")
		})
	}
}

// TestStaleMutationSourceCreatePatternCoverage covers CREATE value coverage: a
// created node's and a created relationship's property value derived from a
// stale source image must reject retryably, not create an entity carrying the
// stale value.
func TestStaleMutationSourceCreatePatternCoverage(t *testing.T) {
	runStaleMutationSourceCases(t, []staleMutationSourceCase{
		{
			name:       "create_node_property",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) CREATE (c:Copy {x: n.x})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "create_anonymous_node_property",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) CREATE (:Copy {x: n.x})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "create_edge_property",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'a'}), (:Doc {id:'b'})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (a:Doc {id:'a'}), (b:Doc {id:'b'}) CREATE (a)-[:COPY {w: n.x}]->(b)",
			observe:    "MATCH (:Doc {id:'a'})-[r:COPY]->(:Doc {id:'b'}) RETURN count(r)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "create_edge_property_inline_node",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'b'})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (b:Doc {id:'b'}) CREATE (a:Ann {tag: n.x})-[:COPY {w: n.x}]->(b)",
			observe:    "MATCH (a:Ann)-[r:COPY]->(:Doc {id:'b'}) RETURN count(a)",
			preserved:  [][]interface{}{{int64(0)}},
		},
	})
}

// TestStaleMutationSourceMergePatternCoverage covers MERGE: a matched or
// created relationship's property value derived from a stale source image must
// reject retryably.
func TestStaleMutationSourceMergePatternCoverage(t *testing.T) {
	runStaleMutationSourceCases(t, []staleMutationSourceCase{
		{
			name:       "merge_edge_property",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'a'}), (:Doc {id:'b'})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (a:Doc {id:'a'}), (b:Doc {id:'b'}) MERGE (a)-[:COPY {w: n.x}]->(b)",
			observe:    "MATCH (:Doc {id:'a'})-[r:COPY]->(:Doc {id:'b'}) RETURN count(r)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "merge_node_property",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) MERGE (c:Copy {x: n.x})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "merge_on_create_set_value",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) MERGE (k:Key {id:'k'}) ON CREATE SET k.w = n.x",
			observe:    "MATCH (k:Key {id:'k'}) RETURN count(k)",
			preserved:  [][]interface{}{{int64(0)}},
		},
	})
}

// TestStaleMutationSourceForeachCoverage covers FOREACH: a created entity's
// property value and the list that decides the body's mutations both derive
// from stale source images.
func TestStaleMutationSourceForeachCoverage(t *testing.T) {
	runStaleMutationSourceCases(t, []staleMutationSourceCase{
		{
			name:       "foreach_create_property",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) FOREACH (i IN [1] | CREATE (:Copy {x: n.x}))",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "foreach_list_expression",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) FOREACH (i IN [n.x] | CREATE (:Copy {x: 1}))",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "foreach_nested_set",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) FOREACH (i IN [1] | SET m.copy = n.x)",
			observe:    "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preserved:  [][]interface{}{{int64(-1)}},
		},
	})
}

// TestStaleMutationSourceControllingPredicateCoverage covers the predicates
// that admit a row to a mutation: a WHERE reading a stale source that gates a
// literal SET on another entity, a DELETE of another entity, and a DELETE of
// the source itself.
func TestStaleMutationSourceControllingPredicateCoverage(t *testing.T) {
	runStaleMutationSourceCases(t, []staleMutationSourceCase{
		{
			name:       "where_gates_set_literal_on_other_node",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WHERE n.x = 0 SET m.copy = 1",
			observe:    "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preserved:  [][]interface{}{{int64(-1)}},
		},
		{
			name:       "where_gates_delete_other_node",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WHERE n.x = 0 DELETE m",
			observe:    "MATCH (m:Doc {id:'m'}) RETURN count(m)",
			preserved:  [][]interface{}{{int64(1)}},
		},
		{
			name:       "where_gates_delete_same_source",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) WHERE n.x = 0 DELETE n",
			observe:    "MATCH (n:Doc {id:'n'}) RETURN count(n)",
			preserved:  [][]interface{}{{int64(1)}},
		},
		{
			name:       "where_gates_create",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) WHERE n.x = 0 CREATE (:Copy {x: 1})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "with_drops_predicate_binding",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WHERE n.x = 0 WITH m SET m.copy = 1",
			observe:    "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preserved:  [][]interface{}{{int64(-1)}},
		},
		{
			name:       "with_where_keeps_binding",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, n WHERE n.x = 0 SET m.copy = 1",
			observe:    "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preserved:  [][]interface{}{{int64(-1)}},
		},
		{
			name:       "with_where_dropped_by_aggregation",
			seed:       []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WHERE n.x = 0 WITH m, count(*) AS c SET m.copy = 1",
			observe:    "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preserved:  [][]interface{}{{int64(-1)}},
		},
	})
}

// TestStaleMutationSourceCreatePatternLineagePropagation covers the canonical
// lineage paths into a CREATE value: scalar alias, map projection, aggregate
// and UNWIND.
func TestStaleMutationSourceCreatePatternLineagePropagation(t *testing.T) {
	runStaleMutationSourceCases(t, []staleMutationSourceCase{
		{
			name:       "with_scalar_alias",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) WITH n.x AS before CREATE (:Copy {x: before + 1})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "with_map_projection",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) WITH {x: n.x} AS payload CREATE (:Copy {x: payload.x})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "with_collect_alias",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) WITH collect(n.x) AS xs CREATE (:Copy {x: xs[0]})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
		{
			name:       "unwind_list_alias",
			seed:       []string{"CREATE (:Doc {id:'n', x:0})"},
			snapshot:   "MATCH (n:Doc {id:'n'}) RETURN n.x",
			expected:   [][]interface{}{{int64(0)}},
			peer:       "MATCH (n:Doc {id:'n'}) SET n.x = 1",
			staleWrite: "MATCH (n:Doc {id:'n'}) WITH [n.x] AS xs UNWIND xs AS before CREATE (:Copy {x: before})",
			observe:    "MATCH (c:Copy) RETURN count(c)",
			preserved:  [][]interface{}{{int64(0)}},
		},
	})
}

// TestMutationSourceSnapshotAndLiteralControls preserves the behaviors the
// mutation-source guard must not break: a read-only transaction keeps snapshot
// isolation against a peer commit, a literal write with no stale derivation or
// controlling predicate commits, and a write admitted by a predicate on its own
// freshly refreshed target applies the current state instead of keeping the
// stale decision.
func TestMutationSourceSnapshotAndLiteralControls(t *testing.T) {
	ctx := context.Background()

	t.Run("read_only_snapshot_isolation", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0})", nil)
		require.NoError(t, err)
		reader := beginTransactionForStaleWriteTest(t, ctx, store, "reader")
		observed, err := reader.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)
		_, err = setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x = 1", nil)
		require.NoError(t, err)
		again, err := reader.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, again.Rows, "a read-only transaction keeps its pinned snapshot")
		_, err = reader.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "a read-only transaction must not conflict with a peer commit")
	})

	t.Run("independent_literal_write", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})", nil)
		require.NoError(t, err)
		writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
		observed, err := writer.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)
		_, err = setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x = 1", nil)
		require.NoError(t, err)
		_, err = writer.Execute(ctx, "MATCH (m:Doc {id:'m'}) SET m.copy = 99", nil)
		require.NoError(t, err)
		_, err = writer.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "a literal write derived from no stale source must commit")
		preserved, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(99)}}, preserved.Rows)
	})

	t.Run("refreshed_target_applies_current_state", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0})", nil)
		require.NoError(t, err)
		writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
		observed, err := writer.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)
		_, err = setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x = 1", nil)
		require.NoError(t, err)
		result, err := writer.Execute(ctx, "MATCH (n:Doc {id:'n'}) WHERE n.x = 0 SET n.y = 1", nil)
		require.NoError(t, err)
		require.Equal(t, 0, result.Stats.PropertiesSet, "the committed image no longer admits the row")
		_, err = writer.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err)
		observedFinal, err := setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x, n.y", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(1), nil}}, observedFinal.Rows)
	})

	t.Run("deleted_source_rejects_gated_delete", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})", nil)
		require.NoError(t, err)
		writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
		observed, err := writer.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)
		_, err = setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) DELETE n", nil)
		require.NoError(t, err)
		requireStaleSourceWriteRejected(t, ctx, setup, writer,
			"MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WHERE n.x = 0 DELETE m",
			"MATCH (m:Doc {id:'m'}) RETURN count(m)")
		preserved, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN count(m)", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(1)}}, preserved.Rows)
	})
}
