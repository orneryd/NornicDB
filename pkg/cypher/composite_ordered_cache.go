package cypher

import (
	"context"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// collectCachedCompositePage is an ordered alternative before the generic
// index-seed planner copies a prefix's entire posting. The storage owner
// declines when it cannot certify a committed cut; the existing projected
// top-K path then considers the ordinary candidates.
func (e *StorageExecutor) collectCachedCompositePage(ctx context.Context, pattern nodePatternInfo, where string, hint pipelineMatchPhysicalHint) ([]*storage.Node, bool, error) {
	if len(pattern.labels) != 1 || hint.distinctPrimary || !hint.single || len(hint.writeTail) != 0 || !hint.servesOrder(ctx, where) ||
		hint.orderRows.rows < 1 || hint.orderRows.rows > maxCompositeProjectedPage || hasPatternOrSubquery(where) {
		return nil, false, nil
	}
	prepared := nodeSeekPlanFor(ctx, where, pattern.variable)
	if len(pattern.properties) == 0 {
		forms := prepared.points(ctx)
		if forms.equality == nil && len(forms.equalityConjuncts) == 0 {
			return nil, false, nil
		}
	}
	if e.fineGrainedGraph != nil {
		return declineCompositeOrder(ctx, "fine-grained visibility")
	}
	if e.queryPropertyDecayEnabled() {
		return declineCompositeOrder(ctx, "projected property decay")
	}
	store := e.getStorage(ctx)
	if _, transactional := nativeTransactionView(store); transactional {
		return declineCompositeOrder(ctx, "transaction-local view")
	}
	reader, ok := store.(storage.CompositeOrderedPageReader)
	if !ok {
		return nil, false, nil
	}
	if _, viewport := TemporalViewportFromContext(ctx); viewport {
		return declineCompositeOrder(ctx, "temporal viewport")
	}
	schema := store.GetSchema()
	if schema == nil {
		return nil, false, nil
	}
	if schema.HasPendingWriteSource() {
		return declineCompositeOrder(ctx, "write-behind visibility")
	}
	var scratch [4]*storage.CompositeIndex
	indexes, err := schema.AppendSeekableMultiPropertyIndexes(ctx, pattern.labels[0], scratch[:0])
	if err != nil || len(indexes) == 0 {
		return nil, false, err
	}
	form := prepared.order(ctx, e, hint.orderExpr)
	if !form.direct || len(form.specs) != 1 {
		return declineCompositeOrder(ctx, "requires one direct sort property")
	}
	order := form.specs[0]
	var best *storage.CompositeIndex
	var bestProps map[string]interface{}
	var longest int
	for _, index := range indexes {
		props, covered := e.compositeSeekPrefix(ctx, index, pattern.properties, prepared)
		if covered > longest && covered < len(index.Properties) && index.Properties[covered] == order.propName {
			best, bestProps, longest = index, props, covered
		}
	}
	if best == nil {
		return declineCompositeOrder(ctx, "no equality prefix ends before the sort key")
	}
	projection, safe, _ := pipelineLabelScanProjectionForHint(ctx, pattern, where, hint)
	if !safe || len(projection) == 0 {
		return declineCompositeOrder(ctx, "requires a complete property projection")
	}
	if !slices.Contains(projection, order.propName) {
		projection = append(slices.Clip(projection), order.propName)
	}
	var valueScratch [4]any
	values := valueScratch[:0]
	for _, property := range best.Properties[:longest] {
		values = append(values, bestProps[property])
	}
	req := storage.CompositeOrderedPageRequest{
		Index: best, Prefix: values, Projection: projection, Limit: hint.orderRows.rows,
		Descending: order.descending, NonNull: form.nonNull,
		Bounds: form.bounds.propertyBounds(getParamsFromContext(ctx)),
	}
	if profileRuntimeFromContext(ctx) != nil {
		req.OnFallback = func(reason string) { profileCompositeOrderFallback(ctx, reason) }
	}
	return attemptedRead(ctx, func(attempt context.Context) ([]*storage.Node, bool, error) {
		asked := askCondition(attempt, where)
		holds := func(*storage.Node) bool { return true }
		if where != "" {
			holds = e.compileNodeWhereFilter(asked.ctx, pattern.variable, where)
		}
		return reader.ReadCompositeOrderedPage(attempt, req, func(node *storage.Node) (bool, bool) {
			keep := e.pipelineNodeMatchesPattern(attempt, node, pattern) && asked.answered(holds(node))
			return keep, asked.stops()
		})
	})
}

func declineCompositeOrder(ctx context.Context, reason string) ([]*storage.Node, bool, error) {
	profileCompositeOrderFallback(ctx, reason)
	return nil, false, ctx.Err()
}

func profileCompositeOrderFallback(ctx context.Context, reason string) {
	_, observation := profileRuntimeInvocation(ctx, "CompositeOrderFallback", reason, 0)
	observation.invocationRows(0)
}
