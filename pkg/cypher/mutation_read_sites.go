package cypher

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// mutationReadSite identifies a compiler read, not a runtime observation or a
// property name. Plans are immutable after compilation; cached scopes and their
// sync.Map are never copied. A handle from another plan is not interchangeable.
type mutationReadSite struct {
	plan    *mutationReadPlan
	ordinal int
}

func (plan *mutationReadPlan) readSite(ordinal int) (mutationReadSite, error) {
	if plan == nil || ordinal < 0 || ordinal >= len(plan.reads) {
		return mutationReadSite{}, errors.New("mutation read site ordinal is outside its compiled plan")
	}
	return mutationReadSite{plan, ordinal}, nil
}

// mutationSiteOwner is an opt-in, serial statement lease. It is not installed by
// ordinary execution. Its caller closes it after all scope users and producers
// finish, before staged settlement or tracker reuse. No context/rows/Tx are kept.
type mutationSiteOwner struct {
	memory     memoryRetention
	plan       *mutationReadPlan
	views      *mutationProjectedScope
	selections *mutationSiteSelection
	failure    error
	closed     bool
	// native and context exist only for a live native publication lease. They
	// are cleared at close; imported descriptors retain neither of them.
	native  *storage.BadgerTransaction
	context context.Context
}

type mutationSiteSelection struct {
	ordinals []int
	outer    bool
	next     *mutationSiteSelection
}

type mutationProjectedScope struct {
	base      *mutationScope
	selection *mutationSiteSelection
	owner     *mutationSiteOwner
	next      *mutationProjectedScope
	exposed   storage.MutationReadScope
}

// The legacy branch holds only its original scope pointer. Projected Of stores
// a separate proxy; no selector fields are added to cached plans or scopes.
type mutationScopeView struct {
	*mutationScope
	projection *mutationProjectedScope
	work       *mutationNamesWork
}

func newMutationSiteOwner(scope *memoryScope, plan *mutationReadPlan) (*mutationSiteOwner, error) {
	if plan == nil {
		return nil, errors.New("mutation site owner requires a compiled plan")
	}
	lease := memoryRetention{scope: scope}
	if err := lease.grow(int64(unsafe.Sizeof(mutationSiteOwner{}))); err != nil {
		lease.close()
		return nil, err
	}
	return &mutationSiteOwner{memory: lease, plan: plan}, nil
}

// newNativeMutationSiteOwner shares the exact site selector and quota owner,
// importing only exposed Names that native End may retain. Temporary Decided
// projections remain query-owned for their synchronous Settle call.
// The caller must End native reads before close, then immediately settle staged
// memory at the existing serial statement boundary after producers have joined.
func newNativeMutationSiteOwner(ctx context.Context, scope *memoryScope, plan *mutationReadPlan, native *storage.BadgerTransaction) (*mutationSiteOwner, error) {
	if native == nil {
		return nil, errors.New("native mutation site owner requires a transaction")
	}
	owner, err := newMutationSiteOwner(scope, plan)
	if err != nil {
		return nil, err
	}
	owner.native, owner.context = native, ctx
	return owner, nil
}

func (owner *mutationSiteOwner) check() error {
	if owner == nil {
		return errors.New("missing mutation site owner")
	}
	if owner.closed {
		return errors.New("mutation site owner is closed")
	}
	return owner.failure
}

func (owner *mutationSiteOwner) grow(bytes int64) error {
	if err := owner.check(); err != nil {
		return err
	}
	if err := owner.memory.grow(bytes); err != nil {
		owner.failure = err
		return err
	}
	return nil
}

func (owner *mutationSiteOwner) close() {
	if owner == nil || owner.closed {
		return
	}
	owner.closed = true
	owner.native, owner.context = nil, nil
	for view := owner.views; view != nil; {
		next := view.next
		// An escaped scope remains a closed proxy and conservatively means whole,
		// never an apparently valid empty dependency. Consumers also report failure.
		view.exposed = storage.MutationReadScope{Of: view}
		view.base = nil
		view.selection = nil
		view.next = nil
		view = next
	}
	for selection := owner.selections; selection != nil; {
		next := selection.next
		selection.ordinals = nil
		selection.next = nil
		selection = next
	}
	owner.views = nil
	owner.selections = nil
	owner.plan = nil
	owner.memory.close()
	owner.memory.scope = nil
}

// partition explicitly returns both contributions. Unknown Of is wholly
// residual; outer demands are also residual, not guessed from the inner plan.
// Empty selection selects no local read; whole selection still retains outer
// and opaque demands. No caller is authorized here to discard either result.
func (owner *mutationSiteOwner) partition(known *storage.MutationReadScope, sites []mutationReadSite) (selected, residual *storage.MutationReadScope, err error) {
	if err = owner.check(); err != nil {
		return
	}
	for _, site := range sites {
		if site.plan != owner.plan || site.ordinal < 0 || site.ordinal >= len(owner.plan.reads) {
			err = errors.New("mutation site selection belongs to a different plan or invalid ordinal")
			return
		}
	}
	view, e := mutationScopeViewOf(known)
	if e != nil {
		err = e
		return
	}
	if view.mutationScope == nil {
		return nil, known, nil
	}
	if view.plan != owner.plan {
		return nil, nil, errors.New("mutation scope belongs to a different compiled plan")
	}
	if view.projection != nil {
		return nil, nil, errors.New("mutation scope is already partitioned")
	}
	// Charge both exact-capacity ordinal arrays and selection nodes before making
	// either. Strings and source syntax remain borrowed compiler metadata.
	n := len(owner.plan.reads)
	if err = owner.grow(int64(2*unsafe.Sizeof(mutationSiteSelection{})) + int64(n)*int64(unsafe.Sizeof(int(0)))); err != nil {
		return
	}
	chosen := make([]int, 0, n)
	for _, site := range sites {
		if !slices.Contains(chosen, site.ordinal) {
			chosen = append(chosen, site.ordinal)
		}
	}
	slices.Sort(chosen)
	// One array backs both immutable disjoint selections, avoiding a second
	// full-plan allocation. The exposed slices cannot append into their neighbor.
	all := chosen[:n]
	count := len(chosen)
	next := count
	for ordinal := range n {
		if _, found := slices.BinarySearch(chosen, ordinal); !found {
			all[next] = ordinal
			next++
		}
	}
	yes := &mutationSiteSelection{ordinals: all[:count:count], next: owner.selections}
	no := &mutationSiteSelection{ordinals: all[count:n:n], outer: true, next: yes}
	owner.selections = no
	selected, err = owner.wrap(known, yes)
	if err != nil {
		return nil, nil, err
	}
	residual, err = owner.wrap(known, no)
	if err != nil {
		return nil, nil, err
	}
	return
}

func mutationScopeViewOf(known *storage.MutationReadScope) (mutationScopeView, error) {
	if known == nil {
		return mutationScopeView{}, nil
	}
	switch scope := known.Of.(type) {
	case *mutationScope:
		return mutationScopeView{mutationScope: scope}, nil
	case *mutationProjectedScope:
		if scope == nil || scope.owner == nil {
			return mutationScopeView{}, errors.New("invalid mutation scope projection")
		}
		if err := scope.owner.check(); err != nil {
			return mutationScopeView{}, err
		}
		if scope.base == nil || scope.base.plan != scope.owner.plan {
			return mutationScopeView{}, errors.New("mutation scope projection changed compiled plan")
		}
		return mutationScopeView{mutationScope: scope.base, projection: scope}, nil
	default:
		return mutationScopeView{}, nil
	}
}

func (owner *mutationSiteOwner) wrap(known *storage.MutationReadScope, selection *mutationSiteSelection) (*storage.MutationReadScope, error) {
	base, ok := known.Of.(*mutationScope)
	if !ok || base == nil || base.plan != owner.plan {
		return nil, errors.New("cannot project a foreign mutation scope")
	}
	if err := owner.grow(int64(unsafe.Sizeof(mutationProjectedScope{}))); err != nil {
		return nil, err
	}
	view := &mutationProjectedScope{base: base, selection: selection, owner: owner, next: owner.views, exposed: *known}
	owner.views = view
	view.exposed.Of = view
	names, _ := (mutationScopeView{mutationScope: base, projection: view}).names(nil)
	if err := owner.check(); err != nil {
		return nil, err
	}
	if owner.native != nil {
		ctx := owner.context
		if ctx == nil {
			return nil, errors.New("native mutation read has no live context")
		}
		var err error
		names, err = owner.native.ImportMutationReadNames(ctx, names, owner.grow)
		if err != nil {
			owner.failure = err
			return nil, err
		}
	}
	view.exposed.Names = names
	return &view.exposed, nil
}

func (view mutationScopeView) derive(known *storage.MutationReadScope) (*storage.MutationReadScope, error) {
	if view.projection == nil {
		return known, nil
	}
	return view.projection.owner.wrap(known, view.projection.selection)
}

func deriveMutationReadScope(original, known *storage.MutationReadScope) (*storage.MutationReadScope, error) {
	view, err := mutationScopeViewOf(original)
	if err != nil {
		return nil, err
	}
	return view.derive(known)
}

func withDerivedMutationReadScope(ctx context.Context, known *storage.MutationReadScope) context.Context {
	scope, err := deriveMutationReadScope(storage.MutationReadScopeOf(ctx), known)
	if err != nil {
		recordExpressionFailure(ctx, err)
		// Retain an opaque native contribution if an internal caller ignores the
		// expression error. Never return a narrowed partial scope on refusal.
		return storage.WithMutationReadScope(ctx, mutationReadOfAProcedure)
	}
	return storage.WithMutationReadScope(ctx, scope)
}

func (view mutationScopeView) names(counts func(mutationRead) bool) (*storage.MutationReadNames, bool) {
	if view.projection == nil {
		return view.mutationScope.names(counts)
	}
	owner, selection := view.projection.owner, view.projection.selection
	if err := owner.check(); err != nil {
		return nil, true
	}
	if selection.outer {
		for outer := view.outer; outer != nil; {
			parent, err := mutationScopeViewOf(outer)
			if err != nil {
				owner.failure = err
				return nil, true
			}
			if parent.mutationScope == nil {
				break
			}
			outer = parent.outer
		}
	}
	allocation := mutationNamesAllocation{owner: owner, work: view.work, ordinals: selection.ordinals}
	return view.mutationScope.namesAllocated(nil, selection.outer, counts, &allocation)
}

func mutationProjectionFailure(handed []*storage.MutationReadScope) error {
	for _, known := range handed {
		if _, err := mutationScopeViewOf(known); err != nil {
			return fmt.Errorf("mutation read projection: %w", err)
		}
	}
	return nil
}

// Later scopes are resident through their complete consumer lifetime.
func mutationProjectionOwner(handed []*storage.MutationReadScope) *mutationSiteOwner {
	for _, known := range handed {
		if projection, ok := known.Of.(*mutationProjectedScope); ok {
			return projection.owner
		}
	}
	return nil
}
