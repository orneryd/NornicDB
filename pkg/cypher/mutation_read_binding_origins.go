package cypher

import (
	"context"
	"errors"
	"strings"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/storage"
)

type mutationDerivedRunKey struct{}

// mutationDerivedBinding records a real MATCH delivery under a compiler binding.
// The native hand-out is an opaque observation identity, not a node pointer or
// an inferred origin from a caller's object shape. Only the canonical MATCH
// admission owner creates these receipts. A caller/import binding cannot acquire
// one just by containing a Node with old hand-out metadata.
type mutationDerivedBinding struct {
	domain      *mutationDerivedDomain
	observation storage.MutationPendingObservation
	pending     []*mutationDerivedPendingUse
	binding     statementBindingID
	handed      *storage.MutationRead
	node        storage.NodeID
	edge        storage.EdgeID
}

func recordMutationDerivedBindings(ctx context.Context, store storage.Engine, row pipelineRow) {
	run, _ := ctx.Value(mutationDerivedRunKey{}).(*mutationDerivedRun)
	frame, observed := mutationReadUseFrameOf(ctx)
	if run == nil || !observed || frame.owner != run.uses {
		return
	}
	wrapper, native := nativeTransactionView(store)
	if !native || wrapper.tx != run.wrapper.tx {
		return
	}
	for _, binding := range run.program.bindings {
		// A retained/imported/parameter binding predates this MATCH declaration.
		// Matching it again does not redefine its provenance.
		if binding.start < frame.clauseStart || binding.end > frame.clauseEnd {
			continue
		}
		value, present := row[binding.name]
		if !present {
			continue
		}
		node, edge := entityOf(value)
		handed := storage.MutationReadOf(node, edge)
		var physical storage.MutationPendingObservation
		if run.pending != nil {
			observed, err := run.pending.Observation(ctx, node, edge)
			if err != nil && !errors.Is(err, storage.ErrInvalidData) {
				recordExpressionFailure(ctx, err)
				return
			}
			physical = observed
		}
		if handed == nil && physical == (storage.MutationPendingObservation{}) {
			continue
		}
		known := false
		for _, receipt := range run.bindings {
			if receipt.binding == binding.id && ((handed != nil && receipt.handed == handed) || (physical != (storage.MutationPendingObservation{}) && receipt.observation == physical)) {
				known = true
				break
			}
		}
		if known {
			continue
		}
		observation, pending, err := run.admitPendingBinding(ctx, binding.id, node, edge)
		if err != nil {
			recordExpressionFailure(ctx, err)
			return
		}
		if handed == nil && observation == (storage.MutationPendingObservation{}) {
			continue
		}
		bytes := int64(unsafe.Sizeof(mutationDerivedBinding{}))
		if node != nil {
			bytes += int64(len(node.ID))
		}
		if edge != nil {
			bytes += int64(len(edge.ID))
		}
		if err := run.memory.grow(bytes); err != nil {
			recordExpressionFailure(ctx, err)
			return
		}
		if err := run.reserveBindingSlot(); err != nil {
			recordExpressionFailure(ctx, err)
			return
		}
		receipt := &mutationDerivedBinding{binding: binding.id, handed: handed, observation: observation, pending: pending, domain: mutationDerivedDomainFromContext(ctx)}
		if node != nil {
			receipt.node = storage.NodeID(strings.Clone(string(node.ID)))
		}
		if edge != nil {
			receipt.edge = storage.EdgeID(strings.Clone(string(edge.ID)))
		}
		run.bindings = append(run.bindings, receipt)
	}
}

// transferBindingOrigin follows an actually evaluated direct alias. A native
// hand-out identifies the registered delivery; a matching entity ID alone does
// not. The immutable ID backing remains owned by the original run receipt.
func (run *mutationDerivedRun) transferBindingOrigin(ctx context.Context, source, target statementBindingID, value any) error {
	node, edge := entityOf(value)
	var origin *mutationDerivedBinding
	for _, receipt := range run.bindings {
		if receipt.binding == target && run.bindingImageMatches(ctx, receipt, node, edge) {
			return nil
		}
		if receipt.binding == source && run.bindingImageMatches(ctx, receipt, node, edge) {
			origin = receipt
		}
	}
	if origin == nil {
		return nil
	}
	if err := run.memory.grow(int64(unsafe.Sizeof(mutationDerivedBinding{}))); err != nil {
		return err
	}
	if err := run.reserveBindingSlot(); err != nil {
		return err
	}
	copy := *origin
	copy.binding = target
	run.bindings = append(run.bindings, &copy)
	return nil
}

// inputValue refreshes only explicit registered deliveries through the
// comparison's policy view. Projected node capability preserves its visibility
// contract; a policy wrapper without it receives the normal full query read.
// The caller keeps the returned body charge until its evaluation ends.
func (run *mutationDerivedRun) inputValue(ctx context.Context, executor *StorageExecutor, value any, properties []string) (any, int64, error) {
	origin, native := value.(*mutationDerivedBinding)
	if !native {
		return value, 0, nil
	}
	store := executor.getStorage(ctx)
	var result any
	var bytes int64
	var err error
	if origin.node != "" {
		var node *storage.Node
		if projected, ok := store.(storage.ProjectedNodeReader); ok && properties != nil {
			node, err = projected.GetNodeProjected(ctx, origin.node, properties)
		} else {
			node, err = executor.getQueryNode(ctx, store, origin.node)
		}
		result, bytes = node, storage.EstimateNodeReadCacheBytes(node)
	} else {
		var edge *storage.Edge
		edge, err = store.GetEdge(ctx, origin.edge)
		result, bytes = edge, storage.EstimateEdgeReadCacheBytes(edge)
	}
	if errors.Is(err, storage.ErrNotFound) {
		return nil, 0, storage.ErrConflict
	}
	if err != nil {
		return nil, 0, err
	}
	if err := run.memory.grow(bytes); err != nil {
		return nil, 0, err
	}
	return result, bytes, nil
}

// inputOrigin requires both an exact compiled external use and the
// actual registered native delivery. A caller node, an earlier statement's
// hand-out, or an equal entity ID cannot acquire refresh authority here.
func (run *mutationDerivedRun) inputOrigin(ctx context.Context, name string, value any, first, last int) *mutationDerivedBinding {
	node, edge := entityOf(value)
	for _, use := range run.program.uses {
		if use.name != name || use.start < first || use.end > last || use.binding == 0 {
			continue
		}
		for _, origin := range run.bindings {
			if origin.binding == use.binding && run.bindingImageMatches(ctx, origin, node, edge) {
				return origin
			}
		}
	}
	return nil
}

func (run *mutationDerivedRun) bindingImageMatches(ctx context.Context, origin *mutationDerivedBinding, node *storage.Node, edge *storage.Edge) bool {
	if handed := storage.MutationReadOf(node, edge); handed != nil {
		return origin.handed == handed
	}
	if run.pending == nil || origin.observation == (storage.MutationPendingObservation{}) {
		return false
	}
	observed, err := run.pending.Observation(ctx, node, edge)
	return err == nil && observed == origin.observation
}

// Binding receipts escape by pointer, never by the containing slice. Reserve
// the complete replacement before allocation, then retire only the old array.
func (run *mutationDerivedRun) reserveBindingSlot() error {
	if len(run.bindings) < cap(run.bindings) {
		return nil
	}
	capacity := max(1, 2*cap(run.bindings))
	bytes := int64(capacity) * int64(unsafe.Sizeof((*mutationDerivedBinding)(nil)))
	if err := run.memory.grow(bytes); err != nil {
		return err
	}
	old := run.bindings
	run.bindings = make([]*mutationDerivedBinding, len(old), capacity)
	copy(run.bindings, old)
	clear(old)
	run.memory.give(int64(cap(old)) * int64(unsafe.Sizeof((*mutationDerivedBinding)(nil))))
	return nil
}
