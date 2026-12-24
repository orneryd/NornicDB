package cypher

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
)

// Pattern values are consumed before actions take source write locks. A later
// source refresh must never certify a value already copied into MERGE identity.
func TestMutationSourceMergePatternReadPrecedesSourceAction(t *testing.T) {
	for _, tc := range []struct {
		name, seed, query, observe string
		rejected, fresh, stale     [][]interface{}
	}{
		{"on_create", "CREATE(:Source{x:0})", "MATCH(s) MERGE(out:Out{copy:s.x}) ON CREATE SET s.x=2", "MATCH(s:Source) OPTIONAL MATCH(out:Out) RETURN s.x,out.copy ORDER BY out.copy", [][]interface{}{{int64(1), nil}}, [][]interface{}{{int64(2), int64(1)}}, [][]interface{}{{int64(2), int64(0)}}},
		{"on_match", "CREATE(:Source:Out{x:0,copy:0})", "MATCH(s) MERGE(out:Out{copy:s.x}) ON MATCH SET s.x=2", "MATCH(s:Source),(out:Out) RETURN s.x,out.copy ORDER BY out.copy", [][]interface{}{{int64(1), int64(0)}}, [][]interface{}{{int64(1), int64(0)}, {int64(1), int64(1)}}, [][]interface{}{{int64(2), int64(0)}}},
		{"bound_relationship_create", "CREATE(:Source{x:0})", "MATCH(s) CREATE(a:Anchor),(b:Target) MERGE(a)-[:LINK{copy:s.x}]->(b) ON CREATE SET s.x=2", "MATCH(s:Source) OPTIONAL MATCH(:Anchor)-[r:LINK]->(:Target) RETURN s.x,r.copy ORDER BY r.copy", [][]interface{}{{int64(1), nil}}, [][]interface{}{{int64(2), int64(1)}}, [][]interface{}{{int64(2), int64(0)}}},
		{"whole_path_create", "CREATE(:Source{x:0})", "MATCH(s) MERGE(:Anchor)-[:LINK{copy:s.x}]->(:Target) ON CREATE SET s.x=2", "MATCH(s:Source) OPTIONAL MATCH(:Anchor)-[r:LINK]->(:Target) RETURN s.x,r.copy ORDER BY r.copy", [][]interface{}{{int64(1), nil}}, [][]interface{}{{int64(2), int64(1)}}, [][]interface{}{{int64(2), int64(0)}}},
		{"bound_relationship_match", "CREATE(s:Source{x:0})-[:LINK{copy:0}]->(s)", "MATCH(s) MERGE(s)-[:LINK{copy:s.x}]->(s) ON MATCH SET s.x=2", "MATCH(s:Source)-[r:LINK]->(s) RETURN s.x,r.copy ORDER BY r.copy", [][]interface{}{{int64(1), int64(0)}}, [][]interface{}{{int64(1), int64(0)}, {int64(1), int64(1)}}, [][]interface{}{{int64(2), int64(0)}}},
		{"whole_path_match", "CREATE(s:Source:Anchor:Target{x:0})-[:LINK{copy:0}]->(s)", "MATCH(s) MERGE(:Anchor)-[:LINK{copy:s.x}]->(:Target) ON MATCH SET s.x=2", "MATCH(s:Source),()-[r:LINK]->() RETURN s.x,r.copy ORDER BY r.copy", [][]interface{}{{int64(1), int64(0)}}, [][]interface{}{{int64(1), int64(0)}, {int64(1), int64(1)}}, [][]interface{}{{int64(2), int64(0)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{tc.seed}, snapshot: "MATCH(s:Source) RETURN s.x", snapshotRows: [][]interface{}{{int64(0)}},
				peer: "MATCH(s:Source) SET s.x=1", staleWrite: tc.query, observeTarget: tc.observe,
				rejectedTarget: tc.rejected, refreshedTarget: tc.fresh, staleTarget: tc.stale, checkRetry: true, retryTarget: tc.fresh,
			})
		})
	}
}

func TestMutationSourceSameSetClauseKeepsReadAndLockOrder(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		allow       bool
	}{
		{"native", "MATCH(s) SET s.copy=s.x,s.x=2", true},
		{"native_alias", "MATCH(s) WITH s,s AS a SET a.copy=s.x,s.x=2", true},
		{"frozen_scalar", "MATCH(s) WITH s,s.x AS old SET s.copy=old,s.x=2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Source{x:0,copy:-1})"}, snapshot: "MATCH(s:Source) RETURN s.x", snapshotRows: [][]interface{}{{int64(0)}},
				peer: "MATCH(s:Source) SET s.x=1", staleWrite: tc.query, allowCommit: tc.allow,
				observeTarget: "MATCH(s:Source) RETURN s.x,s.copy", rejectedTarget: [][]interface{}{{int64(1), int64(-1)}}, refreshedTarget: [][]interface{}{{int64(2), int64(1)}}, staleTarget: [][]interface{}{{int64(2), int64(0)}},
			})
		})
	}
}

// The prepared context must not retain a closed factory scope, and frozen
// scalar origins must be present before the caller can mutate a native source.
func TestMutationSourcePatternBindingRetainsConsumedOriginAtValueBoundary(t *testing.T) {
	for _, expression := range []string{"s.x", "coalesce(s.x,0)"} {
		t.Run(expression, func(t *testing.T) {
			executor, _ := newTestExecutor(t)
			ctx := withPipelineMutationSources(t.Context())
			ctx, outer := pipelineBeginObservationScope(ctx)
			defer outer.finish()
			pipelineObserveEntityRead(ctx, &storage.Node{ID: "parent"})
			row := pipelineRow{"s": &storage.Node{ID: "source", Properties: map[string]interface{}{"x": int64(0)}}}
			prepared, _, err := executor.bindPatternProperties(ctx, "(out:Out{copy:"+expression+"})", row)
			require.NoError(t, err)
			observations, ok := pipelineRowSourcesOf(row).expressionSources(expression)
			require.True(t, ok)
			variable := "s"
			if expression != "s.x" {
				variable = "" // An observation at run time does not know the name.
			}
			require.Equal(t, []pipelineEntitySource{{id: "source", variable: variable, required: true, frozenSnapshot: true}}, observations)
			require.Same(t, outer.capture, pipelineCaptureFromContext(prepared))
			require.Same(t, outer, prepared.Value(pipelineObservationScopeKey{}))
			require.False(t, outer.sealed)
		})
	}
}
