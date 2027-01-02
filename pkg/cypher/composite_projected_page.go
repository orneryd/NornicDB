package cypher

import (
	"context"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const maxCompositeProjectedPage = 256

// askCompositePageCondition prepares the residual predicate with its own
// failure slot. Both composite readers may abandon a speculative page, so the
// ordinary MATCH decides whether an expression failure is visible.
func (e *StorageExecutor) askCompositePageCondition(ctx context.Context, variable, where string) (askedCondition, FilterFunc) {
	conditionCtx, asked := askCondition(ctx, where)
	if where == "" {
		return asked, func(*storage.Node) bool { return true }
	}
	return asked, e.compileNodeWhereFilter(conditionCtx, variable, where)
}

// collectCompositeProjectedPage reads the same composite candidates as the
// ordinary MATCH. It evaluates every candidate before choosing the page, but
// keeps only the projected bodies the page can return. It needs no ordered
// posting or publication proof beyond the ordinary candidate read.
func (e *StorageExecutor) collectCompositeProjectedPage(ctx context.Context, plan nodeIndexCandidatePlan, hint pipelineMatchPhysicalHint) ([]*storage.Node, bool, error) {
	if plan.route != nodeCandidateInline || plan.projection == nil || e.fineGrainedGraph != nil ||
		hint.distinctPrimary || len(hint.writeTail) != 0 || !hint.single || !hint.servesOrder(ctx, plan.where) ||
		hint.orderRows.rows < 1 || hint.orderRows.rows > maxCompositeProjectedPage ||
		plan.candidateCount() <= hint.orderRows.rows {
		return nil, false, nil
	}
	store := plan.seek.store
	if _, transactional := nativeTransactionView(store); transactional ||
		plan.seek.schema.HasPendingWriteSource() || storageHasDecayFiltering(store) {
		return nil, false, nil
	}
	form := nodeSeekPlanFor(ctx, plan.where, plan.pattern.variable).order(ctx, e, hint.orderExpr)
	if !form.direct {
		return nil, false, nil
	}
	leading := false
	for _, read := range plan.seek.inlineReads() {
		if read.composite != nil && !read.full && read.composite.Properties[read.covered] == form.specs[0].propName {
			leading = true
			break
		}
	}
	if !leading {
		return nil, false, nil
	}
	projection := plan.projection
	for _, spec := range form.specs {
		if !slices.Contains(projection, spec.propName) {
			projection = append(slices.Clip(projection), spec.propName)
		}
	}
	return attemptedRead(ctx, func(attempt context.Context) ([]*storage.Node, bool, error) {
		asked, holds := e.askCompositePageCondition(attempt, plan.pattern.variable, plan.where)
		req := nodeCandidateRead{
			policy:     nodeCandidateReadInline,
			projection: projection,
			limit:      hint.orderRows,
			admits: func(node *storage.Node) bool {
				return e.pipelineNodeMatchesPattern(attempt, node, plan.pattern) &&
					asked.answered(holds(node))
			},
			stop: asked.stops,
			ordered: &indexedOrderHeap{compare: func(a, b *storage.Node) int {
				return e.compareIndexedOrderNodes(a, b, form.specs)
			}},
		}
		nodes, err := e.readNodeCandidates(attempt, store, plan.ids.ids(), req, &plan.seek)
		return nodes, !asked.stops(), err
	})
}
