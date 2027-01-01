package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// mutationNodeReadAdmission is the complete logical node admission of one
// compiled MATCH occurrence. Its predicate is the canonical predicate program,
// not the equality subset used to choose a physical index.
//
// This unit is deliberately separate from native population callbacks: those
// callbacks hold tx.mu, while a predicate can read graph data. Its caller must
// supply the executor and context of the comparison read view, with the actual
// input bindings of this occurrence. It retains neither that view nor a row.
// The comparison context must own isolated read receipts: pattern admission
// calls rejectCandidate and must never settle the original transaction's
// native guards. That isolation is an integration gate, not guard erasure.
// Deciding which predicates may be re-evaluated belongs to the derived fact's
// read-effect contract; constructing this value does not authorize replay of
// an opaque callback or turn a MATCH into a population dependency.
type mutationNodeReadAdmission struct {
	pattern   nodePatternInfo
	predicate *rowPredicateProgram
}

func (admission *mutationNodeReadAdmission) holds(ctx context.Context, executor *StorageExecutor, node *storage.Node, input pipelineRow) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := getExpressionFailure(ctx); err != nil {
		return false, err
	}
	if node == nil {
		return false, nil
	}
	if value, bound := input[admission.pattern.variable]; bound {
		if !pipelineBindingValuesEqual(value, node) {
			return false, nil
		}
	}
	if !executor.pipelineNodeMatchesPattern(ctx, node, admission.pattern) {
		return false, getExpressionFailure(ctx)
	}
	if admission.predicate == nil {
		return true, nil
	}
	// Input bindings belong to the producer. Predicate evaluation may bind
	// its statement context temporarily, so never mutate the borrowed map.
	// Keys and values are borrowed; only the new map header, key/value
	// headers and bucket shares belong to this invocation. Deep estimation
	// would charge the producer's strings and node bodies a second time.
	bytes := int64(mapHeaderBytes) + int64(len(input)+1)*(stringHeaderBytes+valueSlotBytes+mapEntryBytes)
	if memory := memoryScopeFromContext(ctx); memory != nil {
		if err := memory.grow(bytes); err != nil {
			return false, err
		}
		// This map is temporary even if evaluation allocates other values.
		// Release only its own backing, not a whole-scope before/after delta.
		defer memory.give(bytes)
	}
	values := make(pipelineRow, len(input)+1)
	for name, value := range input {
		values[name] = value
	}
	values[admission.pattern.variable] = node
	ctx = withExpressionFailureSlot(ctx)
	accepted := admission.predicate.holds(executor, ctx, values)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := getExpressionFailure(ctx); err != nil {
		return false, err
	}
	return accepted, nil
}
