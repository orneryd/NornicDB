package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestEntityValuedCaseAliasRetainsBranchSourceForStaleSet reproduces the
// review gap where an entity-valued CASE alias drops the provenance of the
// bindings the CASE expression read. The stale writer observed p.flag = 1 and
// chose n1/r1; a peer then commits p.flag = 0. The SET value is derived from
// that stale predicate source, so the writer must fail retryably instead of
// silently committing the value from the branch that the stale predicate
// chose. The SET currently records only the selected entity and omits the
// predicate's entity source from the row binding's provenance.
func TestEntityValuedCaseAliasRetainsBranchSourceForStaleSet(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name              string
		seed              []string
		snapshot          string
		expectedSnapshot  [][]interface{}
		peerCommit        string
		staleWrite        string
		observe           string
		preservedTarget   [][]interface{}
		preservedPeerFlag [][]interface{}
	}{
		{
			name: "node-valued alias",
			seed: []string{
				"CREATE (:Doc {id:'p', flag:1}), (:Doc {id:'n1', x:11}), (:Doc {id:'n2', x:22}), (:Doc {id:'m', copy:-1})",
			},
			snapshot:         "MATCH (p:Doc {id:'p'}), (n1:Doc {id:'n1'}), (n2:Doc {id:'n2'}) RETURN p.flag, n1.x, n2.x",
			expectedSnapshot: [][]interface{}{{int64(1), int64(11), int64(22)}},
			peerCommit:       "MATCH (p:Doc {id:'p'}) SET p.flag = 0",
			staleWrite: "MATCH (p:Doc {id:'p'}), (n1:Doc {id:'n1'}), (n2:Doc {id:'n2'}), (m:Doc {id:'m'}) " +
				"WITH m, CASE WHEN p.flag = 1 THEN n1 ELSE n2 END AS src " +
				"SET m.copy = src.x",
			observe:           "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preservedTarget:   [][]interface{}{{int64(-1)}},
			preservedPeerFlag: [][]interface{}{{int64(0)}},
		},
		{
			name: "edge-valued alias",
			seed: []string{
				"CREATE (:Doc {id:'p', flag:1}), (:Doc {id:'a1'}), (:Doc {id:'b1'}), (:Doc {id:'a2'}), (:Doc {id:'b2'}), (:Doc {id:'m', copy:-1})",
				"MATCH (a1:Doc {id:'a1'}), (b1:Doc {id:'b1'}), (a2:Doc {id:'a2'}), (b2:Doc {id:'b2'}) " +
					"CREATE (a1)-[:LINK {weight:5}]->(b1), (a2)-[:LINK {weight:7}]->(b2)",
			},
			snapshot:         "MATCH (p:Doc {id:'p'}) RETURN p.flag",
			expectedSnapshot: [][]interface{}{{int64(1)}},
			peerCommit:       "MATCH (p:Doc {id:'p'}) SET p.flag = 0",
			staleWrite: "MATCH (p:Doc {id:'p'}), (a1:Doc {id:'a1'})-[r1:LINK]->(b1:Doc {id:'b1'}), " +
				"(a2:Doc {id:'a2'})-[r2:LINK]->(b2:Doc {id:'b2'}), (m:Doc {id:'m'}) " +
				"WITH m, CASE WHEN p.flag = 1 THEN r1 ELSE r2 END AS src " +
				"SET m.copy = src.weight",
			observe:           "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preservedTarget:   [][]interface{}{{int64(-1)}},
			preservedPeerFlag: [][]interface{}{{int64(0)}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			for _, statement := range tc.seed {
				_, err := setup.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
			}

			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			observed, err := writer.Execute(ctx, tc.snapshot, nil)
			require.NoError(t, err)
			require.Equal(t, tc.expectedSnapshot, observed.Rows, "the writer pins its pre-commit snapshot")

			_, err = setup.Execute(ctx, tc.peerCommit, nil)
			require.NoError(t, err)

			requireStaleSourceWriteRejected(t, ctx, setup, writer, tc.staleWrite, tc.observe)

			target, err := setup.Execute(ctx, tc.observe, nil)
			require.NoError(t, err)
			require.Equal(t, tc.preservedTarget, target.Rows, "the rejected stale write must roll back the target")
			flag, err := setup.Execute(ctx, "MATCH (p:Doc {id:'p'}) RETURN p.flag", nil)
			require.NoError(t, err)
			require.Equal(t, tc.preservedPeerFlag, flag.Rows, "the peer commit must be preserved")
		})
	}
}

// TestCartesianAggregateMultiWorkerDoesNotDoubleChargePartialSourceMetadata
// reproduces the review gap where a forced multi-worker Cartesian aggregate
// charges a partition's source metadata once while the worker aggregates the
// group and again at merge when the partial group first becomes a result
// group. The grouping keys are unique per row, so every row forms exactly one
// group regardless of which worker takes which job: the total worker charge
// and the duplicated merge charge do not depend on goroutine scheduling.
// ForcedWorkers=1 takes the no-merge path and measures the valid source
// volume; the multi-worker total must charge that same volume once.
func TestCartesianAggregateMultiWorkerDoesNotDoubleChargePartialSourceMetadata(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})

	executor, _ := newTestExecutor(t)
	patterns := []struct {
		variable string
		nodes    []*storage.Node
	}{
		{
			variable: "a",
			nodes: []*storage.Node{
				{ID: "a0", Properties: map[string]interface{}{"key": int64(0)}},
				{ID: "a1", Properties: map[string]interface{}{"key": int64(1)}},
			},
		},
		{
			variable: "b",
			nodes: []*storage.Node{
				{ID: "b0", Properties: map[string]interface{}{"key": int64(0)}},
				{ID: "b1", Properties: map[string]interface{}{"key": int64(1)}},
			},
		},
	}
	const clause = "RETURN a.key AS key, b.key AS side, count(*) AS total"

	run := func(forcedWorkers int) (int64, []*pipelineAggregateGroup) {
		t.Helper()
		tracker := newTestMemoryTracker("nornic")
		t.Cleanup(tracker.end)
		tracker.limit = 1 << 30
		ctx := context.WithValue(context.Background(), memoryScopeKey{}, &tracker.root)
		ctx = withPipelineMutationSources(withExpressionFailureSlot(ctx))
		groups, handled, err := executor.tryCartesianAggregatePartitions(ctx, patterns,
			returnProjectionPlanFor(context.Background(), clause), forcedWorkers)
		require.NoError(t, err)
		require.True(t, handled)
		require.Len(t, groups, 4, "each (a.key, b.key) combination is its own result group regardless of partitioning")
		require.NoError(t, tracker.err())
		return tracker.used.Load(), groups
	}

	singleUsed, _ := run(1)
	require.Greater(t, singleUsed, int64(0),
		"memoryAccount.close returns only unspent credit; the partial group's spent metadata stays charged")

	multiUsed, multiGroups := run(2)
	for _, group := range multiGroups {
		require.NotEmpty(t, pipelineAggregateSourceSets(group))
	}
	require.Equal(t, singleUsed, multiUsed,
		"multi-worker merge must not charge the partial group's already-charged source metadata again")
}
