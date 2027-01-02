package cypher

import (
	"context"
	"errors"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
)

type mutationDerivedManifest struct {
	binding statementBindingID
	sites   []mutationReadSite
}

type mutationDerivedPendingUse struct {
	handle          storage.MutationPendingUse
	at              int
	direct, derived bool
}

// pendingManifests partitions exact property occurrences; whole/opaque reads
// and every unselected occurrence remain mandatory. Actual delivery admission
// is separate and occurs only in matchedRowScope, after legacy Bind/Hold.
func (run *mutationDerivedRun) pendingManifests(ctx context.Context, clause pipelineClause) ([]storage.MutationPendingManifest, []mutationDerivedManifest, error) {
	scope := mutationScopeOf(ctx)
	if scope == nil {
		return nil, nil, nil
	}
	first, last := clause.syntax.Span()
	bindingCount := 0
	for _, binding := range run.program.bindings {
		if binding.start < first || binding.end > last {
			continue
		}
		for _, read := range scope.plan.reads {
			if read.kind == mutationReadProperty && read.isOf(func(name string) bool { return name == binding.name }) {
				bindingCount++
				break
			}
		}
	}
	if bindingCount == 0 {
		return nil, nil, nil
	}
	if err := run.memory.grow(int64(bindingCount) * (int64(unsafe.Sizeof(storage.MutationPendingManifest{})) + int64(unsafe.Sizeof(mutationDerivedManifest{})))); err != nil {
		return nil, nil, err
	}
	manifests := make([]storage.MutationPendingManifest, 0, bindingCount)
	bindings := make([]mutationDerivedManifest, 0, bindingCount)
	for _, binding := range run.program.bindings {
		if binding.start < first || binding.end > last {
			continue
		}
		count := 0
		for _, read := range scope.plan.reads {
			if read.kind == mutationReadProperty && read.isOf(func(name string) bool { return name == binding.name }) {
				count++
			}
		}
		if count == 0 {
			continue
		}
		if run.sites == nil {
			owner, err := newNativeMutationSiteOwner(ctx, run.memory.scope, scope.plan, run.wrapper.tx)
			if err != nil {
				return nil, nil, err
			}
			run.sites = owner
		}
		bytes := int64(count)*(int64(unsafe.Sizeof(mutationReadSite{}))+int64(unsafe.Sizeof((*storage.MutationReadScope)(nil)))) + int64(unsafe.Sizeof((*storage.MutationReadScope)(nil)))
		if err := run.memory.grow(bytes); err != nil {
			return nil, nil, err
		}
		sites := make([]mutationReadSite, 0, count)
		for ordinal, read := range scope.plan.reads {
			if read.kind == mutationReadProperty && read.isOf(func(name string) bool { return name == binding.name }) {
				sites = append(sites, mutationReadSite{scope.plan, ordinal})
			}
		}
		known := scope.nameScope(binding.name)
		_, residual, err := run.sites.partition(known, sites)
		if err != nil {
			return nil, nil, err
		}
		selected := make([]*storage.MutationReadScope, 0, count)
		for _, site := range sites {
			if err := run.sites.grow(int64(unsafe.Sizeof(mutationSiteSelection{})) + int64(unsafe.Sizeof(int(0)))); err != nil {
				return nil, nil, err
			}
			selection := &mutationSiteSelection{ordinals: []int{site.ordinal}, next: run.sites.selections}
			run.sites.selections = selection
			projected, err := run.sites.wrap(known, selection)
			if err != nil {
				return nil, nil, err
			}
			selected = append(selected, projected)
		}
		manifests = append(manifests, storage.MutationPendingManifest{Scope: known, Selected: selected, Mandatory: []*storage.MutationReadScope{residual}})
		bindings = append(bindings, mutationDerivedManifest{binding: binding.id, sites: sites})
	}
	return manifests, bindings, nil
}

func (run *mutationDerivedRun) admitPendingBinding(ctx context.Context, binding statementBindingID, node *storage.Node, edge *storage.Edge) (storage.MutationPendingObservation, []*mutationDerivedPendingUse, error) {
	var zero storage.MutationPendingObservation
	domain := mutationDerivedDomainFromContext(ctx)
	if domain == nil || domain.run != run || run.pending == nil {
		return zero, nil, nil
	}
	for index, manifest := range domain.manifests {
		if manifest.binding != binding {
			continue
		}
		observation, err := run.pending.Observation(ctx, node, edge)
		if errors.Is(err, storage.ErrInvalidData) {
			return zero, nil, nil
		} // unregistered delivery stays mandatory
		if err != nil {
			return zero, nil, err
		}
		admitted, err := domain.source.Admit(ctx, observation, index)
		if errors.Is(err, storage.ErrInvalidData) {
			return zero, nil, nil
		} // unknown Bind/Join scope stays mandatory
		if err != nil {
			return zero, nil, err
		}
		bytes := int64(len(manifest.sites)) * (int64(unsafe.Sizeof(mutationDerivedPendingUse{})) + int64(unsafe.Sizeof((*mutationDerivedPendingUse)(nil))))
		if err := run.memory.grow(bytes); err != nil {
			return zero, nil, err
		}
		uses := make([]*mutationDerivedPendingUse, 0, len(manifest.sites))
		for siteIndex, site := range manifest.sites {
			handle, err := admitted.Use(siteIndex)
			if err != nil {
				return zero, nil, err
			}
			uses = append(uses, &mutationDerivedPendingUse{handle: handle, at: site.plan.reads[site.ordinal].at})
		}
		return observation, uses, nil
	}
	return zero, nil, nil
}

func (run *mutationDerivedRun) activatePending(ctx context.Context, uses []*mutationDerivedPendingUse, first, last int) error {
	for _, use := range uses {
		if use.at < first || use.at >= last || use.direct {
			continue
		}
		if err := run.pending.ActivateDirect(ctx, use.handle); err != nil {
			return err
		}
		use.direct = true
	}
	return nil
}

func (run *mutationDerivedRun) activateScalarPending(ctx context.Context, scalar *mutationDerivedScalar) error {
	if scalar.direct {
		return nil
	}
	for _, value := range scalar.input {
		if dependency, ok := value.(*mutationDerivedScalar); ok {
			if err := run.activateScalarPending(ctx, dependency); err != nil {
				return err
			}
			continue
		}
		if origin, ok := value.(*mutationDerivedBinding); ok {
			if err := run.activatePending(ctx, origin.pending, scalar.first, scalar.last); err != nil {
				return err
			}
		}
	}
	scalar.direct = true
	return nil
}

func (run *mutationDerivedRun) resolvePendingInputs(ctx context.Context, comparison *storage.MutationReadComparison, input pipelineRow, first, last int) error {
	for _, value := range input {
		if scalar, ok := value.(*mutationDerivedScalar); ok {
			// This is native demand disposition, never a cached fresh value.
			// The run has one comparison cut; actual direct activation already
			// owns all dependencies and needs no derived resolution.
			if scalar.direct || scalar.resolved {
				continue
			}
			if err := run.resolvePendingInputs(ctx, comparison, scalar.input, scalar.first, scalar.last); err != nil {
				return err
			}
			scalar.resolved = true
			continue
		}
		origin, ok := value.(*mutationDerivedBinding)
		if !ok {
			continue
		}
		for _, use := range origin.pending {
			if use.at < first || use.at >= last || use.direct || use.derived {
				continue
			}
			if err := comparison.ResolvePendingRead(ctx, use.handle, true); err != nil {
				return err
			}
			use.derived = true
		}
	}
	return nil
}

func (run *mutationDerivedRun) activateRemainingPending(ctx context.Context) error {
	for _, origin := range run.bindings {
		for _, use := range origin.pending {
			if use.direct || use.derived {
				continue
			}
			if err := run.pending.PreservePendingRead(ctx, use.handle); err != nil {
				return err
			}
			use.direct = true
		}
	}
	return nil
}
