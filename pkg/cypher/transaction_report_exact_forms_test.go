package cypher

import (
	"context"
	"errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

// These are the seven failing report forms, including self-loop property
// patterns and an unrelated empty read before the peer commits. Keeping the
// fixture independent of the lineage helper prevents a narrower setup from
// silently replacing the reported public behavior.
func TestReportOldValuesDoNotDriveMutations(t *testing.T) {
	for _, tc := range []struct {
		name, write, observe string
		want                 [][]any
	}{
		{"create_node", "MATCH (n:OvN {id:'n'}) CREATE (:OvC {copy:n.x})", "MATCH (c:OvC) RETURN count(c)", [][]any{{int64(0)}}},
		{"create_self_edge", "MATCH (n:OvN {id:'n'}),(m:OvM {id:'n'}) CREATE (m)-[:R {copy:n.x}]->(m)", "MATCH ()-[r:R]->() RETURN count(r)", [][]any{{int64(0)}}},
		{"merge_self_edge", "MATCH (n:OvN {id:'n'}),(m:OvM {id:'n'}) MERGE (m)-[r:R {copy:n.x}]->(m)", "MATCH ()-[r:R]->() RETURN count(r)", [][]any{{int64(0)}}},
		{"foreach_create", "MATCH (n:OvN {id:'n'}) FOREACH (i IN [1] | CREATE (:OvC {copy:n.x}))", "MATCH (c:OvC) RETURN count(c)", [][]any{{int64(0)}}},
		{"where_then_match_set", "MATCH (n:OvN {id:'n'}) WHERE n.x=0 MATCH (m:OvM {id:'n'}) SET m.copy=0", "MATCH (m:OvM {id:'n'}) RETURN m.copy", [][]any{{int64(-1)}}},
		{"where_then_match_delete", "MATCH (n:OvN {id:'n'}) WHERE n.x=0 MATCH (m:OvM {id:'n'}) DETACH DELETE m", "MATCH (m:OvM {id:'n'}) RETURN count(m)", [][]any{{int64(1)}}},
		{"where_binding_shadowed", "MATCH (n:OvN {id:'n'}) WHERE n.x=0 MATCH (m:OvM {id:'n'}) WITH m AS n SET n.copy=0", "MATCH (m:OvM {id:'n'}) RETURN m.copy", [][]any{{int64(-1)}}},
		{"foreach_list_gates_own_literal", "MATCH (n:OvN {id:'n'}) FOREACH (i IN CASE WHEN n.x=0 THEN [1] ELSE [] END | SET n.x=2)", "MATCH (n:OvN {id:'n'}) RETURN n.x", [][]any{{int64(1)}}},
		{"where_delete_source", "MATCH (n:OvN {id:'n'}) WHERE n.x=0 DETACH DELETE n", "MATCH (n:OvN {id:'n'}) RETURN n.x", [][]any{{int64(1)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE (:OvN {id:'n',x:0}),(:OvM {id:'n',copy:-1})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			empty, err := writer.Execute(ctx, "MATCH (u:OvM {id:'unrelated'}) RETURN u.x", nil)
			require.NoError(t, err)
			require.Empty(t, empty.Rows)
			_, err = setup.Execute(ctx, "MATCH (n:OvN {id:'n'}) SET n.x=1", nil)
			require.NoError(t, err)
			requireStaleSourceWriteRejected(t, ctx, setup, writer, tc.write, tc.observe)
			got, err := setup.Execute(ctx, tc.observe, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Rows)
		})
	}
}

func TestReportStaleHolderPredicateDoesNotDeleteUsedNode(t *testing.T) {
	ctx := t.Context()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:H {thing_id:'t',holders:1})", nil)
	require.NoError(t, err)
	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	_, err = writer.Execute(ctx, "MATCH (h:H {thing_id:'other'}) RETURN h.holders", nil)
	require.NoError(t, err)
	_, err = setup.Execute(ctx, "MATCH (h:H {thing_id:'t'}) SET h.holders=h.holders+1", nil)
	require.NoError(t, err)
	requireStaleSourceWriteRejected(t, ctx, setup, writer, "MATCH (h:H {thing_id:'t'}) WHERE h.holders=1 DETACH DELETE h", "MATCH (h:H {thing_id:'t'}) RETURN h.holders")
	got, err := setup.Execute(ctx, "MATCH (h:H {thing_id:'t'}) RETURN h.holders", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2)}}, got.Rows)
}

// Both writers retain a target lock before commit. New predicate-source
// authority must resolve their conflicting decisions without stranding either
// client's lock, rather than introducing a cross-source deadlock.
func TestMutationPredicateObserversResolveConcurrentConflict(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'a',on_call:true}),(:Doc {id:'b',on_call:true})", nil)
	require.NoError(t, err)
	first := beginTransactionForStaleWriteTest(t, ctx, store, "first")
	second := beginTransactionForStaleWriteTest(t, ctx, store, "second")
	_, err = first.Execute(ctx, "MATCH (s:Doc {id:'b'}),(d:Doc {id:'a'}) WHERE s.on_call=true SET d.on_call=false", nil)
	require.NoError(t, err)
	_, err = second.Execute(ctx, "MATCH (s:Doc {id:'a'}),(d:Doc {id:'b'}) WHERE s.on_call=true SET d.on_call=false", nil)
	require.NoError(t, err)
	done := make(chan error, 2)
	for _, writer := range []*StorageExecutor{first, second} {
		go func(writer *StorageExecutor) { _, err := writer.Execute(ctx, "COMMIT", nil); done <- err }(writer)
	}
	successes := 0
	for i := 0; i < 2; i++ {
		err := <-done
		if err == nil {
			successes++
		} else {
			require.True(t, errors.Is(err, storage.ErrConflict) || errors.Is(err, storage.ErrDeadlock), "commit must reject retryably rather than wait until its deadline: %v", err)
		}
	}
	require.Equal(t, 1, successes, "one compatible decision must publish and the stale peer must conflict")
	remaining, err := setup.Execute(ctx, "MATCH (d:Doc) WHERE d.on_call=true RETURN count(d)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, remaining.Rows)
	// Failed owners must release their retained target locks for an ordinary new writer.
	_, err = setup.Execute(ctx, "MATCH (d:Doc) SET d.recovered=true", nil)
	require.NoError(t, err)
}

func TestPredicateRefreshCannotLoseEarlierAdmissionAcrossProjection(t *testing.T) {
	for _, tail := range []string{"WITH n SET n.copy=0", "WITH n AS m SET m.copy=0", "UNWIND [n] AS n SET n.copy=0", "WITH n, n.x AS before SET n.copy=before"} {
		t.Run(tail, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n',x:0,copy:-1})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			_, err = writer.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.x", nil)
			require.NoError(t, err)
			_, err = setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) SET n.x=1", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, "MATCH(n:Doc{id:'n'}) WHERE n.x=0 "+tail, nil)
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			if err != nil {
				require.ErrorIs(t, err, storage.ErrConflict)
				_, _ = writer.Execute(ctx, "ROLLBACK", nil)
			}
			got, err := setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.x,n.copy", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1), int64(-1)}}, got.Rows, "either re-evaluate the actual admission or reject its stale source")
		})
	}
}

func TestMutationSourceDynamicLabelsRetainExistingValidation(t *testing.T) {
	ctx := t.Context()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'source',label:'OldLabel'}),(:Doc {id:'target'})", nil)
	require.NoError(t, err)
	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	_, err = writer.Execute(ctx, "MATCH(n:Doc{id:'source'}) RETURN n.label", nil)
	require.NoError(t, err)
	_, err = setup.Execute(ctx, "MATCH(n:Doc{id:'source'}) SET n.label='NewLabel'", nil)
	require.NoError(t, err)
	requireStaleSourceWriteRejected(t, ctx, setup, writer, "MATCH(n:Doc{id:'source'}),(m:Doc{id:'target'}) SET m:$(n.label)", "MATCH(m:Doc{id:'target'}) RETURN labels(m)")
}

func TestMutationSourceDeduplicationDoesNotCrossNativeOwners(t *testing.T) {
	ctx := t.Context()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n',x:0})", nil)
	require.NoError(t, err)
	first := beginTransactionForStaleWriteTest(t, ctx, store, "first")
	second := beginTransactionForStaleWriteTest(t, ctx, store, "second")
	observed, err := setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n", nil)
	require.NoError(t, err)
	source := observed.Rows[0][0].(*storage.Node)
	row := pipelineRow{"n": source}
	shared := withPipelineMutationSources(ctx, first.txContext.storageWrapper)
	require.NoError(t, recordPipelineMutationSources(shared, first.txContext.storageWrapper, row, []string{"n.x"}, writtenTargets{none: writesNewEntitiesOnly}))
	require.NoError(t, recordPipelineMutationSources(shared, second.txContext.storageWrapper, row, []string{"n.x"}, writtenTargets{none: writesNewEntitiesOnly}))
	_, err = first.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
	_, err = setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x=1", nil)
	require.NoError(t, err)
	_, err = second.Execute(ctx, "CREATE (:OtherNativeOwner {copy:0})", nil)
	require.NoError(t, err)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.ErrorIs(t, err, storage.ErrConflict, "an inherited statement context cannot discard another native owner's dependency")
	got, err := setup.Execute(ctx, "MATCH (n:OtherNativeOwner) RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(0)}}, got.Rows)
}
