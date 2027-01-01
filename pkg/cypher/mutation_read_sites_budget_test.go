package cypher

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// This is a fail-first contract for the unrouted projection component, not a
// reproduction of a shipped product defect or proof of native publication.
func TestMutationReadSitesEmptySelectionFitsMetadataBudget(t *testing.T) {
	const properties = 1000
	const budget = int64(64 << 10)
	expressions := make([]string, properties)
	want := make([]string, properties)
	for i := range properties {
		want[i] = fmt.Sprintf("p%d", i)
		expressions[i] = "n." + want[i]
	}
	// Compiler/cache storage is borrowed by the projection. Compile and obtain
	// the original scope before enabling its separate metadata budget.
	plan := siteTestPlan(t, "MATCH (n) SET n.out=["+strings.Join(expressions, ",")+"]")
	require.Len(t, plan.reads, properties)
	original := plan.scope(mutationScopeKey{name: "n"}, nil)
	slices.Sort(want)
	require.Equal(t, want, original.Names.Properties)
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: budget})
	owner, err := newMutationSiteOwner(&tracker.root, plan)
	require.NoError(t, err)
	defer owner.close() // Also runs on the expected fail-first quota refusal.
	mark := tracker.root.mark()
	selected, residual, err := owner.partition(original, nil)
	require.NoError(t, err, "empty selection plus 1000-property residual must fit a 64 KiB metadata budget")
	require.NotNil(t, selected)
	require.NotNil(t, selected.Names)
	require.True(t, selected.Names.Empty())
	require.NotNil(t, residual)
	require.NotNil(t, residual.Names)
	require.Equal(t, want, residual.Names.Properties)
	require.Empty(t, residual.Names.Labels)
	require.False(t, residual.Names.AllLabels)

	// Count the newly retained object/slice payloads, not a whole-plan multiplier.
	// String bytes, original scope and compiler metadata remain borrowed. The two
	// selector slices have disjoint capacities in one allocation; summing those
	// capacities counts its backing once. Names may be shared or canonical empty.
	retained := int64(unsafe.Sizeof(*owner))
	for selection := owner.selections; selection != nil; selection = selection.next {
		retained += int64(unsafe.Sizeof(*selection)) + int64(cap(selection.ordinals))*int64(unsafe.Sizeof(int(0)))
	}
	seen := make(map[*storage.MutationReadNames]bool)
	for view := owner.views; view != nil; view = view.next {
		retained += int64(unsafe.Sizeof(*view))
		names := view.exposed.Names
		if names == nil || names == original.Names || names == mutationPresence || seen[names] {
			continue
		}
		seen[names] = true
		retained += int64(unsafe.Sizeof(*names)) + int64(cap(names.Properties)+cap(names.Labels))*int64(unsafe.Sizeof(""))
	}
	require.Less(t, retained, budget, "the actual retained metadata payload fits without shrinking the workload")
	resident := owner.memory.held
	require.GreaterOrEqual(t, resident, retained, "reservation cannot omit the owned metadata payload")
	require.LessOrEqual(t, resident, budget)
	require.Equal(t, resident, tracker.used.Load())
	require.Equal(t, resident, tracker.statementResident.Load())
	require.NoError(t, tracker.err())

	require.NoError(t, tracker.root.grow(64))
	tracker.root.releaseSince(mark)
	require.Equal(t, resident, tracker.used.Load(), "nested cleanup must preserve the live projection")
	require.NoError(t, tracker.root.handOver(mark, [][]interface{}{{int64(1)}}))
	require.Equal(t, resident, tracker.statementResident.Load())
	require.Greater(t, tracker.used.Load(), resident, "nested result handoff retains its separate row charge")
	require.True(t, selected.Names.Empty())
	require.Equal(t, want, residual.Names.Properties)
	tracker.root.releaseSince(mark)
	require.Equal(t, resident, tracker.used.Load())
	owner.close()
	owner.close()
	require.Zero(t, tracker.statementResident.Load())
	require.Zero(t, tracker.used.Load())
	require.NoError(t, tracker.err())
	tracker.end()
	requirePoolsEmpty(t, "retention-feature")
}
