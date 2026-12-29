package cypher

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationReadSitesExactCollectionEvaluatesPredicatesOnce(t *testing.T) {
	for _, query := range []string{
		"MATCH (n) WHERE n.x>0 AND n.x<3 SET n.out=[n.x,n.y]",
		"MATCH (n:A) WHERE n:B AND 'C' IN labels(n) SET n.out=n.x",
		"MATCH (n) SET n.out=properties(n)",
	} {
		t.Run(query, func(t *testing.T) {
			plan := siteTestPlan(t, query)
			sites := siteTestHandles(t, plan)
			require.NotEmpty(t, sites)
			tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 64 << 10})
			owner, err := newMutationSiteOwner(&tracker.root, plan)
			require.NoError(t, err)
			defer owner.close()
			selected, _, err := owner.partition(plan.scope(mutationScopeKey{to: mutationStatementEnd}, nil), sites)
			require.NoError(t, err)
			view, err := mutationScopeViewOf(selected)
			require.NoError(t, err)
			resident := owner.memory.held
			var session mutationNamesSession
			defer session.close()
			view.work = session.forOwner(owner)
			var visited []int
			got, any := view.names(func(read mutationRead) bool { visited = append(visited, read.at); return true })
			var wantVisits []int
			want, wantAny := view.mutationScope.names(func(read mutationRead) bool { wantVisits = append(wantVisits, read.at); return true })
			require.Equal(t, wantVisits, visited, "same ordinal order, early whole, and single predicate call as canonical legacy collection")
			require.Equal(t, wantAny, any)
			require.Equal(t, want, got)
			session.close()
			require.Equal(t, resident, owner.memory.held)
			require.Equal(t, resident, tracker.used.Load())
		})
	}
}

func TestMutationReadSitesExactCollectionPeakRefusal(t *testing.T) {
	// Real compiler metadata is created before the independent projection budget.
	expressions := make([]string, 100)
	for i := range expressions {
		expressions[i] = fmt.Sprintf("n.p%d", i)
	}
	plan := siteTestPlan(t, "MATCH(n) SET n.out=["+strings.Join(expressions, ",")+"]")
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4096})
	owner, err := newMutationSiteOwner(&tracker.root, plan)
	require.NoError(t, err)
	defer owner.close()
	ordinal := make([]int, len(plan.reads))
	for i := range ordinal {
		ordinal[i] = i
	}
	allocation := mutationNamesAllocation{owner: owner, ordinals: ordinal}
	// Occupy enough legitimate memory that scratch fits but scratch+result does
	// not. The result reservation must see the actual live scratch overlap.
	require.NoError(t, tracker.root.grow(2000))
	before := owner.memory.held
	calls := 0
	names, _ := plan.collectExactSites(&allocation, func(mutationRead) bool { calls++; return true })
	require.Nil(t, names)
	require.Equal(t, 100, calls)
	requireMemoryError(t, tracker.err(), transactionMemoryLimitCode, transactionMemoryMaxSetting)
	failed := int64(unsafe.Sizeof(storage.MutationReadNames{})) + 100*stringHeaderBytes
	require.Equal(t, before+failed, owner.memory.held, "successful scratch released; failed output reservation remains owned")
	require.Equal(t, int64(2000)+owner.memory.held, tracker.used.Load())
	owner.close()
	require.Equal(t, int64(2000), tracker.used.Load())
	require.Error(t, tracker.err())
}

// Observe accounting inside both callbacks, rather than inferring lifetime from
// a final counter. Native synchronously consumes Decided before returning.
type siteChargedTwoImageRecorder struct {
	siteSettlementRecorder
	tracker  *transactionMemoryTracker
	resident int64
	during   []int64
}

func (r *siteChargedTwoImageRecorder) SettleMutationRead(_ context.Context, _ storage.NodeID, _ storage.EdgeID, split func([]*storage.MutationReadScope, bool) storage.MutationReadSplit) error {
	first := split(r.handed, true)
	r.during = append(r.during, r.tracker.used.Load())
	second := split(r.handed, true)
	r.during = append(r.during, r.tracker.used.Load())
	// Consume both immutable results while the complete native call is active.
	if first.Decided.Empty() || second.Decided.Empty() {
		return fmt.Errorf("missing selected demand")
	}
	if r.during[0] <= r.resident || r.during[1] < r.during[0] {
		return fmt.Errorf("temporary demand released before native call finished")
	}
	return nil
}

func TestMutationReadSitesTemporaryNamesReleaseAfterBothCallbacks(t *testing.T) {
	const query = "MATCH(n) WHERE n.x>0 SET n.y=1"
	plan := siteTestPlan(t, query)
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4096})
	owner, err := newMutationSiteOwner(&tracker.root, plan)
	require.NoError(t, err)
	defer owner.close()
	selected, _, err := owner.partition(plan.scope(mutationScopeKey{name: "n"}, nil), siteTestHandles(t, plan))
	require.NoError(t, err)
	resident := owner.memory.held
	rec := &siteChargedTwoImageRecorder{siteSettlementRecorder: siteSettlementRecorder{handed: []*storage.MutationReadScope{selected}}, tracker: tracker, resident: resident}
	ctx := context.WithValue(t.Context(), mutationReadsKey{}, &mutationReads{plan: plan, start: strings.Index(query, "SET"), decided: strings.Index(query, "SET"), end: len(query), rows: 1})
	for range 100 {
		require.NoError(t, settleLockedTarget(ctx, rec, pipelineRow{"n": &storage.Node{ID: "n"}}, setTargetLock{variable: "n", targets: []string{"n"}}, nil))
		require.Equal(t, resident, owner.memory.held, "repeated native comparison must not accumulate temporary charges")
		require.Equal(t, resident, tracker.used.Load())
		require.Equal(t, []string{"x"}, selected.Names.Properties)
		rec.during = nil
	}
	owner.close()
	require.Zero(t, tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
}

func TestMutationReadSitesOuterUnionRetiresOnlyUnpublishedLocal(t *testing.T) {
	plan := siteTestPlan(t, "MATCH(n) WHERE n.x>0 SET n.y=1")
	outer := &storage.MutationReadScope{Names: &storage.MutationReadNames{Properties: []string{"outer"}}}
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4096})
	owner, err := newMutationSiteOwner(&tracker.root, plan)
	require.NoError(t, err)
	defer owner.close()
	original := plan.scope(mutationScopeKey{name: "n", outer: outer}, nil)
	_, residual, err := owner.partition(original, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"outer", "x"}, residual.Names.Properties)
	resident := owner.memory.held
	view, err := mutationScopeViewOf(residual)
	require.NoError(t, err)
	var session mutationNamesSession
	defer session.close()
	view.work = session.forOwner(owner)
	sentinel := 0
	got, any := view.names(func(read mutationRead) bool {
		if read.at == mutationStatementEnd {
			sentinel++
		}
		return true
	})
	require.True(t, any)
	require.Equal(t, 1, sentinel)
	require.Equal(t, residual.Names, got)
	session.close()
	require.Equal(t, resident, owner.memory.held)
	require.Equal(t, []string{"outer"}, outer.Names.Properties, "borrowed outer demand is untouched")
}
