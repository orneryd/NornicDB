package cypher

import (
	"context"
	"sync"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
)

type mutationDerivedDomainKey struct{}

// A domain belongs to one complete logical read prefix, not its physical
// candidate count. Point/direct guards remain mandatory. The existing Native
// population validator runs once at its original boundary. Only its candidate
// ErrConflict is deferred; neither a callback nor a worker context escapes.
type mutationDerivedDomain struct {
	manifests []mutationDerivedManifest
	prefix    *mutationDerivedPrefix
	source    *storage.MutationPendingSource
	run       *mutationDerivedRun
	mu        sync.Mutex
	legacy    error
}

func (run *mutationDerivedRun) domainContext(ctx context.Context, index int) (context.Context, error) {
	prefix := run.prefix
	if prefix != nil && index > prefix.end {
		prefix = nil
	}
	kind := run.clauses[index].kind
	if kind != pipelineClauseMatch && kind != pipelineClauseOptionalMatch {
		return ctx, nil
	}
	manifests, bindings, err := run.pendingManifests(ctx, run.clauses[index])
	if err != nil {
		return ctx, err
	}
	if prefix == nil && len(manifests) == 0 {
		return ctx, nil
	}
	if run.pending == nil {
		// Nested invocations share the native statement's one pending owner. Its
		// lease remains alive until the canonical outer Native End has released it.
		for other := run.recorded.derived; other != nil; other = other.next {
			if other.pending != nil {
				run.pending = other.pending
				break
			}
		}
		if run.pending == nil {
			run.pendingMemory.memory.scope = run.memory.scope
			session, err := run.wrapper.tx.BeginPendingMutationReads(ctx, run.pendingMemory.grow, run.pendingMemory.give)
			if err != nil {
				return ctx, err
			}
			run.pending = session
		}
	}
	bytes := int64(unsafe.Sizeof(mutationDerivedDomain{})) + 3*valueSlotBytes
	if err := run.memory.grow(bytes); err != nil {
		return ctx, err
	}
	sourceContext, source, err := run.pending.BeginSource(ctx, manifests, prefix != nil)
	if err != nil {
		return ctx, err
	}
	domain := &mutationDerivedDomain{prefix: prefix, source: source, run: run, manifests: bindings}
	run.domains = append(run.domains, domain)
	return context.WithValue(sourceContext, mutationDerivedDomainKey{}, domain), nil
}

func mutationDerivedDomainFromContext(ctx context.Context) *mutationDerivedDomain {
	domain, _ := ctx.Value(mutationDerivedDomainKey{}).(*mutationDerivedDomain)
	return domain
}

// capture does not clear a native guard: the canonical population validators
// return this candidate decision without installing a direct-read poison. Keep
// their first original-boundary verdict if no actual derived use certifies it.
// Other errors (including cancellation and quotas) are never deferred.
func (domain *mutationDerivedDomain) capture(ctx context.Context, failure error) error {
	if !storage.IsMutationPopulationConflict(failure) {
		return failure
	}
	parked, err := domain.source.DeferPopulation(ctx)
	if err != nil {
		return err
	}
	if !parked {
		return failure
	}
	domain.mu.Lock()
	defer domain.mu.Unlock()
	if domain.legacy != nil {
		return nil
	}
	// Native's population conflict is a fmt-wrapped sentinel with one owned
	// message. Its immutable error backing is retained once, never row data.
	bytes := 2*valueSlotBytes + stringHeaderBytes + int64(len(failure.Error()))
	if err := domain.run.domainMemory.grow(bytes); err != nil {
		return err
	}
	domain.legacy = failure
	return nil
}

func (domain *mutationDerivedDomain) used() bool {
	for _, fact := range domain.run.facts {
		if fact.prefix == domain.prefix && fact.used {
			return true
		}
	}
	return false
}

func (domain *mutationDerivedDomain) restore() error {
	// Producers have joined. No re-evaluation can change the original cut,
	// pending-write supersession, or error identity of this decision.
	return domain.legacy
}

func (run *mutationDerivedRun) completeDomains(ctx context.Context) error {
	for _, domain := range run.domains {
		// This records completion of the logical prefix (whose canonical LIMIT and
		// filters are included), not exhaustion of its physical index/stream.
		if err := domain.source.Complete(ctx, false); err != nil {
			return err
		}
	}
	return nil
}

func (run *mutationDerivedRun) closeDomains() {
	for _, domain := range run.domains {
		domain.legacy, domain.prefix, domain.run, domain.source = nil, nil, nil, nil
		domain.manifests = nil
	}
	run.domains = nil
	run.domainMemory.close()
	// Native End already released pending metadata before query close.
	run.pending = nil
	run.pendingMemory.close()
}
