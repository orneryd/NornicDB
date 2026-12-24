package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Equal entity IDs in distinct decisions are not interchangeable proofs.
// A refresh of one criterion must neither mutate an inherited source slice
// nor certify a separate earlier decision about the same entity.
func TestMutationSourceAdmissionScopeCertifiesOnlyItsCriterion(t *testing.T) {
	tx := &storage.BadgerTransaction{}
	store := &transactionStorageWrapper{tx: tx}
	ctx := withPipelineMutationSources(t.Context(), store)
	state := pipelineRecordedSourcesFor(ctx, store)
	state.gateScope = true
	first := []pipelineEntitySource{{id: "test:n"}}
	second := []pipelineEntitySource{{id: "test:n"}}
	node := &storage.Node{ID: "test:n"}
	row := pipelineRow{"n": node}
	pipelineAttachRowSources(row, &pipelineRowSources{gates: map[string][]pipelineEntitySource{"n.x=0": first, "old=0": second}})
	require.NoError(t, recordPipelineMutationSources(ctx, store, row, nil, nil))
	require.Len(t, state.pendingGates, 2)
	guards := pipelineWriteGuards{"n": {{predicate: "n.x=0", reads: []string{"n"}}}}
	require.True(t, pipelineMarkRefreshedTargetsLatest(ctx, row, []setTargetLock{{variable: "n"}}, guards))
	require.True(t, state.pendingGates[&first[0]])
	require.False(t, state.pendingGates[&second[0]], "an older scalar decision retains its own guard")
	require.False(t, first[0].latest, "the original observation remains immutable")
	require.False(t, second[0].latest)
	require.True(t, pipelineRowSourcesOf(row).gates["n.x=0"][0].latest)
}
