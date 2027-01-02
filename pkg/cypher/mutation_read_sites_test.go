package cypher

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// This recorder invokes the actual query settlement callback. It does not
// simulate native conflict decisions or claim a public F4 certificate exists.
type siteSettlementRecorder struct {
	storage.Engine
	storage.MutationSourceRecorder
	handed []*storage.MutationReadScope
	held   bool
	splits []storage.MutationReadSplit
}

func (r *siteSettlementRecorder) SettleMutationRead(_ context.Context, _ storage.NodeID, _ storage.EdgeID, split func([]*storage.MutationReadScope, bool) storage.MutationReadSplit) error {
	r.splits = append(r.splits, split(r.handed, r.held))
	return nil
}
func siteTestPlan(t *testing.T, query string) *mutationReadPlan {
	t.Helper()
	clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), query)
	require.True(t, ok)
	plan := mutationReadPlanFor(clauses[0].syntax)
	require.NotNil(t, plan)
	return plan
}
func siteTestHandles(t *testing.T, plan *mutationReadPlan) []mutationReadSite {
	t.Helper()
	sites := make([]mutationReadSite, len(plan.reads))
	for i := range sites {
		var err error
		sites[i], err = plan.readSite(i)
		require.NoError(t, err)
	}
	return sites
}
func siteTestOwner(t *testing.T, plan *mutationReadPlan) *mutationSiteOwner {
	t.Helper()
	owner, err := newMutationSiteOwner(nil, plan)
	require.NoError(t, err)
	t.Cleanup(owner.close)
	return owner
}
func TestMutationReadSitesSeparateSamePropertyAtLock(t *testing.T) {
	const query = "MATCH (n) WHERE n.x>0 SET n.x=n.x+1"
	plan := siteTestPlan(t, query)
	sites := siteTestHandles(t, plan)
	require.Len(t, sites, 2)
	require.Equal(t, "x", plan.reads[0].name)
	require.Equal(t, "x", plan.reads[1].name)
	require.Less(t, plan.reads[0].at, plan.reads[1].at)
	original := plan.scope(mutationScopeKey{name: "n"}, nil)
	owner := siteTestOwner(t, plan)
	before, after, err := owner.partition(original, sites[:1])
	require.NoError(t, err)
	require.Equal(t, original.Names, before.Names)
	require.Equal(t, original.Names, after.Names, "same property names do not identify the same use")
	writer := &mutationReads{plan: plan, start: strings.Index(query, "SET"), decided: strings.Index(query, "SET"), end: len(query), before: strings.Index(query, "SET"), rows: 1}
	ctx := context.WithValue(t.Context(), mutationReadsKey{}, writer)
	for _, tc := range []struct {
		name  string
		scope *storage.MutationReadScope
		want  []string
	}{{"before", before, []string{"x"}}, {"after", after, nil}, {"legacy", original, []string{"x"}}} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &siteSettlementRecorder{handed: []*storage.MutationReadScope{tc.scope}}
			require.NoError(t, settleLockedTarget(ctx, rec, pipelineRow{"n": &storage.Node{ID: "n"}}, setTargetLock{variable: "n", targets: []string{"n"}}, nil))
			require.Len(t, rec.splits, 1)
			require.NotNil(t, rec.splits[0].Decided)
			require.Equal(t, tc.want, rec.splits[0].Decided.Properties)
		})
	}
	// A checked guard still settles its exact original occurrence, not the other
	// x read. A written guard must retain that earlier dependency instead.
	for _, written := range []bool{false, true} {
		rec := &siteSettlementRecorder{handed: []*storage.MutationReadScope{before}}
		guard := pipelineWriteGuardPart{from: plan.reads[0].at, to: plan.reads[0].at + 1, written: written}
		require.NoError(t, settleLockedTarget(ctx, rec, pipelineRow{"n": &storage.Node{ID: "n"}}, setTargetLock{variable: "n", targets: []string{"n"}}, []pipelineWriteGuardPart{guard}))
		require.Equal(t, !written, rec.splits[0].Decided.Empty())
	}
	// Foreign writer plans do not settle this plan's selected names.
	foreign := siteTestPlan(t, "MATCH (n) WHERE n.x>1 SET n.x=n.x+1")
	ctx = context.WithValue(t.Context(), mutationReadsKey{}, &mutationReads{plan: foreign})
	rec := &siteSettlementRecorder{handed: []*storage.MutationReadScope{after}}
	require.NoError(t, settleLockedTarget(ctx, rec, pipelineRow{"n": &storage.Node{ID: "n"}}, setTargetLock{variable: "n"}, nil))
	require.Equal(t, []string{"x"}, rec.splits[0].Decided.Properties)
}

func TestMutationReadSitesLaterKeepsSelectionAndLease(t *testing.T) {
	const query = "MERGE (n:N {id:1}) SET n.x=n.x+1 SET n.y=n.y+1"
	plan := siteTestPlan(t, query)
	sites := siteTestHandles(t, plan)
	var chosen []mutationReadSite
	for _, site := range sites {
		if plan.reads[site.ordinal].name == "x" || plan.reads[site.ordinal].name == "y" {
			chosen = append(chosen, site)
		}
	}
	require.Len(t, chosen, 2)
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	owner, err := newMutationSiteOwner(&tracker.root, plan)
	require.NoError(t, err)
	defer owner.close()
	mark := tracker.root.mark()
	original := plan.scope(mutationScopeKey{to: mutationStatementEnd}, nil)
	selected, residual, err := owner.partition(original, chosen)
	require.NoError(t, err)
	require.Equal(t, []string{"id"}, residual.Names.Properties)
	writer := &mutationReads{plan: plan, decided: strings.Index(query, "SET"), end: len(query)}
	ctx := context.WithValue(t.Context(), mutationReadsKey{}, writer)
	rec := &siteSettlementRecorder{handed: []*storage.MutationReadScope{selected}}
	require.NoError(t, settleFound(ctx, rec, []*storage.Node{{ID: "n"}}, nil))
	require.True(t, rec.splits[0].Decided.Empty())
	require.Len(t, rec.splits[0].Later, 1)
	later := rec.splits[0].Later[0]
	view, err := mutationScopeViewOf(later)
	require.NoError(t, err)
	require.Same(t, plan, view.plan)
	require.Equal(t, writer.decided, view.since)
	require.Equal(t, []string{"x", "y"}, later.Names.Properties)
	resident := tracker.statementResident.Load()
	require.Positive(t, resident)
	require.NoError(t, tracker.root.grow(99))
	tracker.root.releaseSince(mark)
	require.Equal(t, resident, tracker.used.Load())
	require.NoError(t, tracker.root.handOver(mark, [][]interface{}{{int64(1)}}))
	require.Equal(t, resident, tracker.statementResident.Load())
	require.Greater(t, tracker.used.Load(), resident)
	// Advance the real found-settlement boundary again, preserving the selector
	// on the freshly derived Of rather than rebuilding broad names from the plan.
	writer.decided = strings.LastIndex(query, "SET")
	rec.handed = []*storage.MutationReadScope{later}
	require.NoError(t, settleFound(ctx, rec, []*storage.Node{{ID: "n"}}, nil))
	require.Equal(t, []string{"x"}, rec.splits[1].Decided.Properties)
	require.Len(t, rec.splits[1].Later, 1)
	require.Equal(t, []string{"y"}, rec.splits[1].Later[0].Names.Properties)
	writer.decided = mutationStatementEnd
	rec.handed = rec.splits[1].Later
	require.NoError(t, settleFound(ctx, rec, []*storage.Node{{ID: "n"}}, nil))
	require.Equal(t, []string{"y"}, rec.splits[2].Decided.Properties)
	require.Empty(t, rec.splits[2].Later)
	owner.close()
	owner.close()
	require.Zero(t, tracker.statementResident.Load())
	require.Nil(t, owner.plan)
	require.Nil(t, owner.views)
	require.Nil(t, owner.selections)
	_, err = mutationScopeViewOf(later)
	require.ErrorContains(t, err, "closed")
	rec.handed = []*storage.MutationReadScope{later}
	require.ErrorContains(t, settleFound(ctx, rec, []*storage.Node{{ID: "n"}}, nil), "closed")
	require.Nil(t, rec.splits[len(rec.splits)-1].Decided, "closed scope cannot masquerade as no dependency")
	tracker.root.releaseSince(0)
	require.Zero(t, tracker.used.Load())
}

func TestMutationReadSitesOuterUnknownAndCoverage(t *testing.T) {
	plan := siteTestPlan(t, "MATCH (n) WHERE n.x>0 SET n.y=1")
	sites := siteTestHandles(t, plan)
	require.Len(t, sites, 1)
	outer := &storage.MutationReadScope{Names: &storage.MutationReadNames{Properties: []string{"outer"}}, Of: struct{}{}}
	nested := &sync.Map{}
	original := plan.scope(mutationScopeKey{name: "n", outer: outer}, nested)
	owner := siteTestOwner(t, plan)
	selected, residual, err := owner.partition(original, sites)
	require.NoError(t, err)
	require.Equal(t, []string{"x"}, selected.Names.Properties)
	require.Equal(t, []string{"outer"}, residual.Names.Properties)
	require.Same(t, outer, selected.Of.(*mutationProjectedScope).base.outer)
	// Recomputing Of preserves the selection and includes the outer sentinel only
	// in the residual. The foreign opaque contribution is never passed to decided.
	calls := 0
	opaque := &storage.MutationReadScope{Names: nil, Of: "opaque"}
	split := splitScopes([]*storage.MutationReadScope{selected, residual, opaque}, func(view mutationScopeView) (*storage.MutationReadNames, bool) {
		calls++
		returnNames, _ := view.names(nil)
		return returnNames, true
	})
	require.Equal(t, 2, calls)
	require.Nil(t, split.Decided)
	empty, all, err := owner.partition(original, nil)
	require.NoError(t, err)
	require.True(t, empty.Names.Empty())
	require.Equal(t, original.Names, all.Names)
	got, kept, err := owner.partition(opaque, sites)
	require.NoError(t, err)
	require.Nil(t, got)
	require.Same(t, opaque, kept)
	// Nested plan caches receive the original scope, never a copied plan/map.
	view, err := mutationScopeViewOf(selected)
	require.NoError(t, err)
	through, err := view.derive(view.mutationScope.nameScope("n"))
	require.NoError(t, err)
	require.Equal(t, []string{"x"}, through.Names.Properties)
	require.Same(t, nested, through.Of.(*mutationProjectedScope).base.nested)
	// Outer publication stays resident across the nested owner's cleanup.
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	charged, err := newMutationSiteOwner(&tracker.root, plan)
	require.NoError(t, err)
	defer charged.close()
	mark := tracker.root.mark()
	_, published, err := charged.partition(original, sites)
	require.NoError(t, err)
	held := tracker.statementResident.Load()
	require.NoError(t, tracker.root.grow(100))
	tracker.root.releaseSince(mark)
	require.Equal(t, held, tracker.used.Load())
	require.Equal(t, []string{"outer"}, published.Names.Properties)
}

func TestMutationReadSitesAliasesShadowingAndLegacy(t *testing.T) {
	for _, query := range []string{
		"MATCH (n) WITH n AS a WHERE a.x>0 SET a.y=a.x+1",
		"MATCH (n) WITH n AS a CALL { WITH a MATCH (n) RETURN n AS inner } SET a.y=inner.x",
		"MATCH (n) WHERE EXISTS { MATCH (m) WHERE m.x=n.x RETURN m } SET n.y=1",
	} {
		t.Run(query, func(t *testing.T) {
			plan := siteTestPlan(t, query)
			sites := siteTestHandles(t, plan)
			require.NotEmpty(t, sites)
			original := plan.scope(mutationScopeKey{to: mutationStatementEnd}, nil)
			base := original.Of.(*mutationScope)
			owner := siteTestOwner(t, plan)
			selected, residual, err := owner.partition(original, sites)
			require.NoError(t, err)
			require.Equal(t, original.Names, selected.Names)
			require.True(t, residual.Names.Empty())
			require.Same(t, base, original.Of)
			require.Same(t, original, plan.scope(mutationScopeKey{to: mutationStatementEnd}, nil))
			got := splitScopes([]*storage.MutationReadScope{selected, residual}, func(view mutationScopeView) (*storage.MutationReadNames, bool) {
				names, _ := view.names(nil)
				return names, true
			})
			require.Equal(t, original.Names, got.Decided)
			// An empty selector never grows to the alias/whole-entity read when Of is
			// consulted again. Original zero-selector behavior stays exactly broad.
			got = splitScopes([]*storage.MutationReadScope{residual}, func(view mutationScopeView) (*storage.MutationReadNames, bool) {
				names, _ := view.names(nil)
				return names, true
			})
			require.True(t, got.Decided.Empty())
		})
	}
}

func TestMutationReadSitesValidationAndRefusal(t *testing.T) {
	plan := siteTestPlan(t, "MATCH (n) WHERE n.x>0 SET n.y=1")
	sites := siteTestHandles(t, plan)
	foreign := siteTestPlan(t, "MATCH (n) WHERE n.x>1 SET n.y=1")
	foreignSites := siteTestHandles(t, foreign)
	owner := siteTestOwner(t, plan)
	original := plan.scope(mutationScopeKey{name: "n"}, nil)
	for _, bad := range [][]mutationReadSite{foreignSites, {{plan: plan, ordinal: -1}}, {{plan: plan, ordinal: len(plan.reads)}}} {
		_, _, err := owner.partition(original, bad)
		require.Error(t, err)
	}
	_, _, err := owner.partition(foreign.scope(mutationScopeKey{name: "n"}, nil), sites)
	require.Error(t, err)
	_, err = plan.readSite(-1)
	require.Error(t, err)
	_, err = plan.readSite(len(plan.reads))
	require.Error(t, err)
	selected, _, err := owner.partition(original, sites)
	require.NoError(t, err)
	_, _, err = owner.partition(selected, sites)
	require.ErrorContains(t, err, "already partitioned")
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 256})
	charged, err := newMutationSiteOwner(&tracker.root, plan)
	require.NoError(t, err)
	defer charged.close()
	mark := tracker.root.mark()
	a, b, err := charged.partition(original, sites)
	require.Error(t, err)
	require.Nil(t, a)
	require.Nil(t, b)
	held := charged.memory.held
	require.Equal(t, held, tracker.used.Load())
	require.Equal(t, held, tracker.statementResident.Load())
	tracker.root.releaseSince(mark)
	require.Equal(t, held, tracker.used.Load())
	_, _, again := charged.partition(original, sites)
	require.ErrorIs(t, again, err)
	require.Equal(t, held, charged.memory.held)
	require.True(t, errors.Is(tracker.err(), err), "ignoring projection refusal cannot clear the canonical transaction failure")
	charged.close()
	require.Zero(t, tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
	require.ErrorIs(t, tracker.err(), err)
}

func (r *siteSettlementRecorder) DropMutationCandidates(*storage.MutationReadScope) {}

func TestMutationReadSitesClauseLookupAndClosedContext(t *testing.T) {
	const query = "MATCH (n) WHERE n.x>0 SET n.x=n.x+1"
	clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), query)
	require.True(t, ok)
	plan := mutationReadPlanFor(clauses[0].syntax)
	sites := siteTestHandles(t, plan)
	require.Len(t, sites, 2)
	original := plan.scope(mutationScopeKey{to: mutationStatementEnd}, nil)
	owner := siteTestOwner(t, plan)
	selected, _, err := owner.partition(original, sites[:1])
	require.NoError(t, err)
	ctx := storage.WithMutationReadScope(withExpressionFailureSlot(withPipelineMutationSources(t.Context())), selected)
	before := withClauseReadScope(ctx, clauses[0])
	beforeScope := storage.MutationReadScopeOf(before)
	require.Equal(t, []string{"x"}, beforeScope.Names.Properties)
	after := withClauseReadScope(ctx, clauses[len(clauses)-1])
	afterScope := storage.MutationReadScopeOf(after)
	require.True(t, afterScope.Names.Empty(), "clause derivation cannot restore an excluded same-property site")
	require.Same(t, plan, mutationScopeOf(after).plan)
	calls := 0
	rec := &siteSettlementRecorder{}
	found, err := lookedUp(ctx, rec, func(lookup context.Context) ([]*storage.Node, error) {
		calls++
		scope := storage.MutationReadScopeOf(lookup)
		require.True(t, scope.Candidates)
		view, err := mutationScopeViewOf(scope)
		require.NoError(t, err)
		require.Same(t, plan, view.plan)
		require.NotNil(t, view.projection)
		require.Equal(t, []string{"x"}, scope.Names.Properties)
		return nil, nil
	}, eachNode)
	require.NoError(t, err)
	require.Nil(t, found)
	require.Equal(t, 1, calls)
	owner.close()
	_, err = lookedUp(ctx, rec, func(context.Context) ([]*storage.Node, error) { calls++; return nil, nil }, eachNode)
	require.ErrorContains(t, err, "closed")
	require.Equal(t, 1, calls, "closed lease must reject before lookup callback")
	_ = withClauseReadScope(ctx, clauses[0])
	require.ErrorContains(t, getExpressionFailure(ctx), "closed")
	// Ordinary Of keeps the cached pointer and does not construct a projected
	// scope; this is a behavioral/layout control, not an allocation benchmark.
	plain := storage.WithMutationReadScope(withPipelineMutationSources(t.Context()), original)
	derived := storage.MutationReadScopeOf(withClauseReadScope(plain, clauses[0]))
	_, legacy := derived.Of.(*mutationScope)
	require.True(t, legacy)
	require.Same(t, derived, storage.MutationReadScopeOf(withClauseReadScope(plain, clauses[0])))
}

// Native SettleMutationRead invokes its callback first for the snapshot handout
// and then for the newer-image handout (transaction_mutation_sources.go:944–950).
// This recorder exercises that callback ordering through the actual query
// consumer; native publication and ownership transfer remain separate gates.
type siteTwoImageRecorder struct {
	siteSettlementRecorder
	second []*storage.MutationReadScope
}

func (r *siteTwoImageRecorder) SettleMutationRead(_ context.Context, _ storage.NodeID, _ storage.EdgeID, split func([]*storage.MutationReadScope, bool) storage.MutationReadSplit) error {
	r.splits = append(r.splits, split(r.handed, true))
	r.splits = append(r.splits, split(r.second, true))
	return nil
}

func TestMutationReadSitesLockedTargetRetainsFirstCallbackFailure(t *testing.T) {
	const query = "MATCH (n) WHERE n.x>0 SET n.y=1"
	plan := siteTestPlan(t, query)
	original := plan.scope(mutationScopeKey{name: "n"}, nil)
	owner := siteTestOwner(t, plan)
	projected, _, err := owner.partition(original, siteTestHandles(t, plan))
	require.NoError(t, err)
	owner.close()
	rec := &siteTwoImageRecorder{
		siteSettlementRecorder: siteSettlementRecorder{handed: []*storage.MutationReadScope{projected}},
		second:                 []*storage.MutationReadScope{original},
	}
	writer := &mutationReads{plan: plan, start: strings.Index(query, "SET"), decided: strings.Index(query, "SET"), end: len(query), rows: 1}
	ctx := context.WithValue(t.Context(), mutationReadsKey{}, writer)
	err = settleLockedTarget(ctx, rec, pipelineRow{"n": &storage.Node{ID: "n"}}, setTargetLock{variable: "n", targets: []string{"n"}}, nil)
	require.Len(t, rec.splits, 2, "both native image callbacks must run")
	require.Nil(t, rec.splits[0].Decided, "the failed projected handout must not become an empty guard")
	require.NotNil(t, rec.splits[1].Decided)
	require.Equal(t, []string{"x"}, rec.splits[1].Decided.Properties, "the later legacy handout remains valid")
	require.ErrorContains(t, err, "closed", "the successful newer-image callback cannot erase the snapshot projection failure")
}
