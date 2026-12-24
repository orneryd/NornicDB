package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A rechecked live target cannot certify a scalar already materialized from
// that target's old image, even when both reads occur in the same predicate.
func TestMutationSourceFrozenScalarCannotBeCertifiedByCurrentTarget(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		retryCopy   int64
	}{
		{"mixed_predicate", "MATCH(n:Doc{id:'n'}) WITH n,n.limit AS old WHERE n.x>=old SET n.copy=99", 0},
		{"mixed_inline_pattern", "MATCH(n:Doc{id:'n'}) WITH n,n.limit AS old MATCH(n {limit:old}) SET n.copy=99", 99},
		{"aggregate", "MATCH(n:Doc{id:'n'}) WITH n,sum(n.limit) AS old WHERE n.x>=old SET n.copy=99", 0},
		{"call", "MATCH(n:Doc{id:'n'}) CALL(n) { RETURN n.limit AS old } WITH n,old WHERE n.x>=old SET n.copy=99", 0},
		{"unwind", "MATCH(n:Doc{id:'n'}) UNWIND [n.limit] AS old WITH n,old WHERE n.x>=old SET n.copy=99", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runBoundaryMutationFormCase(t, boundaryMutationFormCase{
				name: tc.name, seed: []string{"CREATE(:Doc{id:'n',x:10,limit:0,copy:0})"},
				snapshot: "MATCH(n:Doc{id:'n'}) RETURN n.x,n.limit", snapshotRows: [][]interface{}{{int64(10), int64(0)}},
				peer: "MATCH(n:Doc{id:'n'}) SET n.limit=20", staleWrite: tc.query,
				observeTarget: "MATCH(n:Doc{id:'n'}) RETURN n.copy", rejectedTarget: [][]interface{}{{int64(0)}}, refreshedTarget: [][]interface{}{{int64(0)}}, staleTarget: [][]interface{}{{int64(99)}},
				observePeer: "MATCH(n:Doc{id:'n'}) RETURN n.limit", peerState: [][]interface{}{{int64(20)}}, checkRetry: true, retryTarget: [][]interface{}{{tc.retryCopy}},
			})
		})
	}
}

// A CASE can return a native entity while retaining an independent scalar
// decision from the same entity. The selected image's refresh must retain it.
func TestMutationSourceFrozenNativeSelectionKeepsItsControlRead(t *testing.T) {
	runBoundaryMutationFormCase(t, boundaryMutationFormCase{
		name: "case_native", seed: []string{"CREATE(:Doc{id:'n',x:10,limit:0,copy:0}),(:Doc{id:'other',x:10,copy:0})"},
		snapshot: "MATCH(n:Doc{id:'n'}) RETURN n.limit", snapshotRows: [][]interface{}{{int64(0)}},
		peer:          "MATCH(n:Doc{id:'n'}) SET n.limit=20",
		staleWrite:    "MATCH(n:Doc{id:'n'}),(m:Doc{id:'other'}) WITH CASE WHEN n.limit=0 THEN n ELSE m END AS picked WHERE picked.x=10 SET picked.copy=99",
		observeTarget: "MATCH(n:Doc{id:'n'}) RETURN n.copy", rejectedTarget: [][]interface{}{{int64(0)}}, refreshedTarget: [][]interface{}{{int64(0)}}, staleTarget: [][]interface{}{{int64(99)}},
		observePeer: "MATCH(n:Doc{id:'n'}) RETURN n.limit", peerState: [][]interface{}{{int64(20)}}, checkRetry: true, retryTarget: [][]interface{}{{int64(0)}},
	})
}

// Entity-key deduplication cannot erase the detached part of a mixed read.
func TestMutationSourceFrozenSnapshotSurvivesDeduplicationAndCertification(t *testing.T) {
	for _, size := range []int{1, 9} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			var set pipelineEntitySourceSet
			set.add(pipelineEntitySource{id: "test:n", latest: true})
			for index := 1; index < size; index++ {
				set.add(pipelineEntitySource{id: fmt.Sprint(index), latest: true})
			}
			set.add(pipelineEntitySource{id: "test:n", required: true, frozenSnapshot: true})
			set.add(pipelineEntitySource{id: "test:n", latest: true})
			require.False(t, set.list[0].latest)
			require.True(t, set.list[0].frozenSnapshot)
			tx := &storage.BadgerTransaction{}
			store := &transactionStorageWrapper{tx: tx}
			ctx := withPipelineMutationSources(t.Context(), store)
			state := pipelineRecordedSourcesFor(ctx, store)
			state.gateScope = true
			state.pendingGates = map[*pipelineEntitySource]bool{&set.list[0]: false}
			node := &storage.Node{ID: "test:n"}
			row := pipelineRow{"n": node}
			pipelineAttachRowSources(row, &pipelineRowSources{
				bindings: map[string][]pipelineEntitySource{"n": set.list},
				gates:    map[string][]pipelineEntitySource{"n.x>=old": set.list},
			})
			guards := pipelineWriteGuards{"n": {{predicate: "n.x>=old", reads: []string{"n", "old"}}}}
			require.True(t, pipelineMarkRefreshedTargetsLatest(ctx, row, []setTargetLock{{variable: "n"}}, guards))
			got := pipelineRowSourcesOf(row)
			require.False(t, got.bindings["n"][0].latest)
			require.False(t, got.gates["n.x>=old"][0].latest)
			require.False(t, state.pendingGates[&set.list[0]])
			require.True(t, set.list[0].frozenSnapshot)
		})
	}
}

func TestMutationSourceRetentionDistinguishesSelectedImagesAndFrozenReads(t *testing.T) {
	for _, tc := range []struct {
		name   string
		value  interface{}
		source pipelineEntitySource
		frozen bool
	}{
		{"scalar", int64(0), pipelineEntitySource{id: "n"}, true},
		{"native_origin", &storage.Node{ID: "n"}, pipelineEntitySource{id: "n"}, false},
		{"native_control", &storage.Node{ID: "n"}, pipelineEntitySource{id: "n", required: true}, true},
		{"native_list_origin", []*storage.Node{{ID: "n"}}, pipelineEntitySource{id: "n"}, false},
		{"native_list_control", []*storage.Node{{ID: "n"}}, pipelineEntitySource{id: "n", required: true}, true},
		{"typed_numeric_list", []float32{1, 2, 3}, pipelineEntitySource{id: "n", required: true}, true},
		{"current_scalar", int64(0), pipelineEntitySource{id: "n", latest: true, required: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := []pipelineEntitySource{tc.source}
			retained := pipelineRetainedValueSources(tc.value, input)
			require.Equal(t, tc.frozen, retained[0].frozenSnapshot)
			require.False(t, input[0].frozenSnapshot, "retention must not mutate inherited provenance")
			if !tc.frozen {
				require.Same(t, &input[0], &retained[0], "unchanged provenance keeps its existing allocation")
			}
		})
	}
}
