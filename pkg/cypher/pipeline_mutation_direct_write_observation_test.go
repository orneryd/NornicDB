package cypher

import (
	"context"
	"testing"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationSourceDirectSetSubqueryKeepsActualReads(t *testing.T) {
	for _, tc := range []struct {
		name, query  string
		stale, fresh interface{}
	}{
		{"count_inline", "MATCH(t:Target) SET t.copy=COUNT{MATCH(s:Source) WHERE s.x=0}", int64(1), int64(0)},
		{"count_with", "MATCH(t:Target) WITH t,COUNT{MATCH(s:Source) WHERE s.x=0} AS copied SET t.copy=copied", int64(1), int64(0)},
		{"exists_inline", "MATCH(t:Target) SET t.copy=EXISTS{MATCH(s:Source) WHERE s.x=0}", true, false},
		{"exists_with", "MATCH(t:Target) WITH t,EXISTS{MATCH(s:Source) WHERE s.x=0} AS copied SET t.copy=copied", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Source{x:0}),(:Target{copy:-1})"},
				snapshot: "MATCH(s:Source) RETURN s.x", snapshotRows: [][]interface{}{{int64(0)}},
				peer: "MATCH(s:Source) SET s.x=1", staleWrite: tc.query,
				observeTarget: "MATCH(t:Target) RETURN t.copy", rejectedTarget: [][]interface{}{{int64(-1)}}, refreshedTarget: [][]interface{}{{tc.fresh}}, staleTarget: [][]interface{}{{tc.stale}},
				observePeer: "MATCH(s:Source) RETURN s.x", peerState: [][]interface{}{{int64(1)}}, checkRetry: true, retryTarget: [][]interface{}{{tc.fresh}},
			})
		})
	}
}

// Whole-node map coercion consumes the source's body even when its identity was
// discovered through a locked anchor. The target wait must not certify it.
func TestMutationSourceWholeEntityMapBeforeTargetWaitKeepsBodyGuard(t *testing.T) {
	store, setup := newMergeRaceStore(t)
	waits := runtimeFixtureOwner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
	ctx := context.Background()
	_, err := setup.Execute(ctx, "CREATE(:Anchor{id:'a'})-[:LINK]->(:Source{id:'s',x:0}),(:Target{id:'t',copy:-1})", nil)
	require.NoError(t, err)
	first := beginTransactionForStaleWriteTest(t, ctx, store, "whole-map-holder")
	_, err = first.Execute(ctx, "MATCH(t:Target{id:'t'}) SET t.touch=1", nil)
	require.NoError(t, err)
	drainMergeKeyWaits(waits)
	done := make(chan error, 1)
	go func() {
		done <- runMergeStatement(ctx, store, true, "MATCH(a:Anchor{id:'a'}) SET a += {} WITH a MATCH(a)-[:LINK]->(s:Source),(t:Target{id:'t'}) SET t += s", nil)
	}()
	secondErr := awaitSecondWriterWaits(t, waits, done, func() error {
		_, err := first.Execute(ctx, "MATCH(s:Source{id:'s'}) SET s.x=1", nil)
		if err != nil {
			return err
		}
		_, err = first.Execute(ctx, "COMMIT", nil)
		return err
	}, "whole-map source before target wait")
	require.ErrorIs(t, secondErr, storage.ErrConflict, "coercing a native entity to a property map consumes its captured body")
	result, err := setup.Execute(ctx, "MATCH(s:Source{id:'s'}),(t:Target{id:'t'}) RETURN s.x,t.x,t.copy,t.touch", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1), nil, int64(-1), int64(1)}}, result.Rows)
}

func TestMutationSourceDirectWriteFactoriesPreserveActualReads(t *testing.T) {
	for _, tc := range []struct {
		name, query, observe   string
		rejected, fresh, stale [][]interface{}
	}{
		{"set_dynamic_key", "MATCH(t:Target) SET t[CASE WHEN EXISTS{MATCH(s:Source) WHERE s.x=0} THEN 'copy' ELSE 'fresh' END]=1", "MATCH(t:Target) RETURN t.copy,t.fresh", [][]interface{}{{int64(-1), nil}}, [][]interface{}{{int64(-1), int64(1)}}, [][]interface{}{{int64(1), nil}}},
		{"remove_dynamic_key", "MATCH(t:Target) REMOVE t[CASE WHEN EXISTS{MATCH(s:Source) WHERE s.x=0} THEN 'keep' ELSE 'other' END]", "MATCH(t:Target) RETURN t.keep,t.other", [][]interface{}{{true, true}}, [][]interface{}{{true, nil}}, [][]interface{}{{nil, true}}},
		{"merge_pattern_endpoint", "MATCH()-[r:LINK]->() MERGE(:Out{copy:endNode(r).x})", "MATCH(out:Out) RETURN out.copy", [][]interface{}{}, [][]interface{}{{int64(1)}}, [][]interface{}{{int64(0)}}},
		{"merge_on_match_endpoint", "MATCH()-[r:LINK]->() MERGE(t:Target{id:'t'}) ON MATCH SET t.copy=endNode(r).x", "MATCH(t:Target) RETURN t.copy", [][]interface{}{{int64(-1)}}, [][]interface{}{{int64(1)}}, [][]interface{}{{int64(0)}}},
		{"merge_on_create_endpoint", "MATCH()-[r:LINK]->() MERGE(out:Out{id:'out'}) ON CREATE SET out.copy=endNode(r).x", "MATCH(out:Out) RETURN out.copy", [][]interface{}{}, [][]interface{}{{int64(1)}}, [][]interface{}{{int64(0)}}},
		{"set_endpoint", "MATCH()-[r:LINK]->(),(t:Target) SET t.copy=endNode(r).x", "MATCH(t:Target) RETURN t.copy", [][]interface{}{{int64(-1)}}, [][]interface{}{{int64(1)}}, [][]interface{}{{int64(0)}}},
		{"set_negative_decision", "MATCH(t:Target) SET t.copy=COUNT{MATCH(s:Source) WHERE s.x=1}", "MATCH(t:Target) RETURN t.copy", [][]interface{}{{int64(-1)}}, [][]interface{}{{int64(1)}}, [][]interface{}{{int64(0)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Anchor)-[:LINK]->(:Source{x:0}),(:Target{id:'t',copy:-1,keep:true,other:true})"},
				snapshot: "MATCH(s:Source) RETURN s.x", snapshotRows: [][]interface{}{{int64(0)}},
				peer: "MATCH(s:Source) SET s.x=1", staleWrite: tc.query,
				observeTarget: tc.observe, rejectedTarget: tc.rejected, refreshedTarget: tc.fresh, staleTarget: tc.stale,
				observePeer: "MATCH(s:Source) RETURN s.x", peerState: [][]interface{}{{int64(1)}}, checkRetry: true, retryTarget: tc.fresh,
			})
		})
	}
}
