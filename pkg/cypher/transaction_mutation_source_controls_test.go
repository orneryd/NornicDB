package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestLatestRefreshedOwnImageValuesRemainCurrentAfterPeerCommit preserves the
// provable latest-value case: a SET that waits for a peer's commit refreshes
// its target image under the entity write lock, so a value later derived from
// that refreshed binding is current for this transaction's remaining
// statements. It must not conflict merely because the target was also an own
// write.
func TestLatestRefreshedOwnImageValuesRemainCurrentAfterPeerCommit(t *testing.T) {
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})", nil)
	require.NoError(t, err)

	waiter := beginTransactionForStaleWriteTest(t, ctx, store, "waiter")
	result, err := waiter.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)

	holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
	_, err = holder.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x = 1", nil)
	require.NoError(t, err)
	_, err = holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)

	_, err = waiter.Execute(ctx, "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) SET n.marker = 1 WITH n, m, n.x AS current SET m.copy = current", nil)
	require.NoError(t, err)
	_, err = waiter.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err, "values derived from the refreshed own write-locked image are current")

	observed, err := setup.Execute(ctx, "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) RETURN n.x, n.marker, m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1), int64(1), int64(1)}}, observed.Rows)
}

// TestDeletedMutationSourceRejectsStaleDerivedSet keeps the public deletion
// control: a peer deletion committed after the writer's snapshot must reject a
// SET value derived from the deleted source retryably, preserving the peer
// deletion and leaving the target write unapplied.
func TestDeletedMutationSourceRejectsStaleDerivedSet(t *testing.T) {
	ctx := context.Background()
	setup, waiter, holder, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})",
	})
	_, err := holder.Execute(ctx, "MATCH (n:Doc {id:'n'}) DELETE n", nil)
	require.NoError(t, err)
	_, err = holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)

	requireStaleSourceWriteRejected(t, ctx, setup, waiter,
		"MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, n.x AS before SET m.copy = before",
		"MATCH (m:Doc {id:'m'}) RETURN m.copy")
	preserved, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(-1)}}, preserved.Rows)
	remaining, err := setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(0)}}, remaining.Rows)
}

// TestPredicateOnlyWriteSkewRemainsAllowed keeps the allowed write-skew
// control: a predicate read decides which entity a literal SET mutates, with
// no mutation value derived from the predicate source. Two concurrent writers
// of different entities must still commit.
func TestPredicateOnlyWriteSkewRemainsAllowed(t *testing.T) {
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'d1', on_call:true}), (:Doc {id:'d2', on_call:true})", nil)
	require.NoError(t, err)

	first := beginTransactionForStaleWriteTest(t, ctx, store, "first")
	second := beginTransactionForStaleWriteTest(t, ctx, store, "second")
	for _, exec := range []*StorageExecutor{first, second} {
		result, err := exec.Execute(ctx, "MATCH (d:Doc) WHERE d.on_call = true RETURN count(d)", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(2)}}, result.Rows)
	}
	_, err = first.Execute(ctx, "MATCH (d:Doc {id:'d1'}) SET d.on_call = false", nil)
	require.NoError(t, err)
	_, err = first.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = second.Execute(ctx, "MATCH (d:Doc {id:'d2'}) SET d.on_call = false", nil)
	require.NoError(t, err)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)

	observed, err := setup.Execute(ctx, "MATCH (d:Doc) WHERE d.on_call = true RETURN count(d)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(0)}}, observed.Rows)
}

// TestMutationSourceMetadataDoesNotEscapeAggregateOrUnwindResults keeps the
// internal provenance slot out of result columns and entity properties across
// aggregate and UNWIND lineage paths.
func TestMutationSourceMetadataDoesNotEscapeAggregateOrUnwindResults(t *testing.T) {
	ctx := context.Background()
	for _, query := range []string{
		"MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH n, m, collect(n.x) AS xs SET m.copy = xs[0] RETURN *",
		"MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, [n.x] AS xs UNWIND xs AS before SET m.copy = before RETURN *",
	} {
		store, setup := newMergeRaceStore(t)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:1}), (:Doc {id:'m', copy:-1})", nil)
		require.NoError(t, err)
		writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
		result, err := writer.Execute(ctx, query, nil)
		require.NoError(t, err)
		require.NotEmpty(t, result.Columns)
		for _, column := range result.Columns {
			require.NotContains(t, column, "$")
			require.NotContains(t, column, "\x00")
			require.NotContains(t, column, "mutation_sources")
		}
		for _, row := range result.Rows {
			require.Len(t, row, len(result.Columns))
			for _, value := range row {
				switch entity := value.(type) {
				case *storage.Node:
					if entity == nil {
						continue
					}
					for property := range entity.Properties {
						require.NotContains(t, property, "mutation_sources")
						require.NotContains(t, property, "\x00")
					}
				case *storage.Edge:
					if entity == nil {
						continue
					}
					for property := range entity.Properties {
						require.NotContains(t, property, "mutation_sources")
						require.NotContains(t, property, "\x00")
					}
				}
			}
		}
		_, err = writer.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err)
	}
}
