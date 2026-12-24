package cypher

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestMutationSourceAnonymousGraphFactoriesKeepActualReads(t *testing.T) {
	for _, tc := range []struct {
		name, query, observe string
		stale, fresh         interface{}
		created              bool
	}{
		{"set_count", "MATCH(t:Target) SET t.copy=COUNT{MATCH(:Source)}", "MATCH(t:Target) RETURN t.copy", int64(1), int64(0), false},
		{"set_exists", "MATCH(t:Target) SET t.copy=EXISTS{MATCH(:Source)}", "MATCH(t:Target) RETURN t.copy", true, false, false},
		{"create_count", "CREATE(:Out{copy:COUNT{MATCH(:Source)}})", "MATCH(out:Out) RETURN out.copy", int64(1), int64(0), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rejected := [][]interface{}{{int64(-1)}}
			if tc.created {
				rejected = [][]interface{}{}
			}
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Source{x:0}),(:Target{copy:-1})"},
				snapshot: "MATCH(s:Source) RETURN s.x", snapshotRows: [][]interface{}{{int64(0)}},
				peer: "MATCH(s:Source) REMOVE s:Source", staleWrite: tc.query,
				observeTarget: tc.observe, rejectedTarget: rejected, refreshedTarget: [][]interface{}{{tc.fresh}}, staleTarget: [][]interface{}{{tc.stale}},
				observePeer: "MATCH(s) WHERE s.x=0 RETURN s:Source", peerState: [][]interface{}{{false}}, checkRetry: true, retryTarget: [][]interface{}{{tc.fresh}},
			})
		})
	}
}

func TestMutationSourceDynamicPatternTokensKeepPrecomputedScalar(t *testing.T) {
	for _, tc := range []struct{ name, query, observe string }{
		{"create_label", "MATCH(s) WITH s.label AS name CREATE(:Out:$(name))", "MATCH(out:Out) RETURN out:Old,out:New"},
		{"merge_label", "MATCH(s) WITH s.label AS name MERGE(:Out:$(name))", "MATCH(out:Out) RETURN out:Old,out:New"},
		{"create_type", "MATCH(s) WITH s.label AS name CREATE(:Start)-[:$(name)]->(:End)", "MATCH(:Start)-[r]->(:End) RETURN type(r)='Old',type(r)='New'"},
		{"merge_type", "MATCH(s) WITH s.label AS name CREATE(a:Start),(b:End) MERGE(a)-[:$(name)]->(b)", "MATCH(:Start)-[r]->(:End) RETURN type(r)='Old',type(r)='New'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Source{label:'Old'})"},
				snapshot: "MATCH(s:Source) RETURN s.label", snapshotRows: [][]interface{}{{"Old"}},
				peer: "MATCH(s:Source) SET s.label='New'", staleWrite: tc.query,
				observeTarget: tc.observe, rejectedTarget: [][]interface{}{}, refreshedTarget: [][]interface{}{{false, true}}, staleTarget: [][]interface{}{{true, false}},
				observePeer: "MATCH(s:Source) RETURN s.label", peerState: [][]interface{}{{"New"}}, checkRetry: true, retryTarget: [][]interface{}{{false, true}},
			})
		})
	}
}

func TestMutationSourceDynamicTokenFactoriesKeepAnonymousReads(t *testing.T) {
	for _, tc := range []struct {
		name, query            string
		rejected, fresh, stale [][]interface{}
	}{
		{"set_label", "MATCH(t:Target) SET t:$(CASE WHEN EXISTS{MATCH(:Source)} THEN 'Old' ELSE 'New' END)", [][]interface{}{{false, false}}, [][]interface{}{{false, true}}, [][]interface{}{{true, false}}},
		{"remove_label", "MATCH(t:Target) SET t:Old:New REMOVE t:$(CASE WHEN EXISTS{MATCH(:Source)} THEN 'Old' ELSE 'New' END)", [][]interface{}{{false, false}}, [][]interface{}{{true, false}}, [][]interface{}{{false, true}}},
		{"create_label", "CREATE(:Target:$(CASE WHEN EXISTS{MATCH(:Source)} THEN 'Old' ELSE 'New' END))", [][]interface{}{{false, false}}, [][]interface{}{{false, false}, {false, true}}, [][]interface{}{{false, false}, {true, false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Source{x:0}),(:Target)"},
				snapshot: "MATCH(s:Source) RETURN s.x", snapshotRows: [][]interface{}{{int64(0)}},
				peer: "MATCH(s:Source) REMOVE s:Source", staleWrite: tc.query,
				observeTarget: "MATCH(t:Target) RETURN t:Old AS old,t:New AS fresh ORDER BY old,fresh", rejectedTarget: tc.rejected, refreshedTarget: tc.fresh, staleTarget: tc.stale,
				observePeer: "MATCH(s) WHERE s.x=0 RETURN s:Source", peerState: [][]interface{}{{false}}, checkRetry: true, retryTarget: tc.fresh,
			})
		})
	}
}

func TestMutationSourceCollectorIncludesGraphEffectsAndTokenValues(t *testing.T) {
	ctx := t.Context()
	const anonymous = "COUNT{MATCH()}"
	expressions, reads := pipelineSetValueExpressions(ctx, []string{"t.copy=" + anonymous})
	require.True(t, reads, "storage effects need no outer or local row references")
	require.Equal(t, []string{anonymous}, expressions)
	executor, _ := newTestExecutor(t)
	for _, tc := range []struct {
		pattern string
		want    []string
	}{
		{"(:Out{copy:" + anonymous + "})", []string{anonymous}},
		{"(:$(oldLabel))", []string{"oldLabel"}},
		{"()-[:$(oldType)]->()", []string{"oldType"}},
		{"(:$('Out'){value:1})", nil},
	} {
		require.Equal(t, tc.want, executor.pipelinePatternValueExpressions(ctx, tc.pattern), tc.pattern)
	}
	const label = "CASE WHEN EXISTS{MATCH(:Source)} THEN 'Old' ELSE 'New' END"
	head, properties := splitNodePatternProperties("(n:$(" + label + "){copy:1})")
	require.Equal(t, "n:$("+label+")", head)
	require.Equal(t, "{copy:1}", properties)
	require.Equal(t, []string{label}, executor.pipelinePatternValueExpressions(ctx, "(:$("+label+"))"))
}
