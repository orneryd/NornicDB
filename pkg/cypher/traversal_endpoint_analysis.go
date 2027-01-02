package cypher

import (
	"context"
	"slices"
	"sync"
)

// traversalUnusedPropertyVariables computes, for every named node variable of
// match, whether no later clause (the RETURN items or the WHERE predicate)
// reads its properties. The map omits variables whose properties are read, so
// a missing entry means "read"; a nil map means "not analysed", which every
// consumer treats as read.
func (e *StorageExecutor) traversalUnusedPropertyVariables(ctx context.Context, match *TraversalMatch, returnItems []returnItem, whereClause string) map[string]bool {
	expressions := make([]string, 0, len(returnItems)+1)
	for _, item := range returnItems {
		expressions = append(expressions, item.expr)
	}
	if whereClause != "" {
		expressions = append(expressions, whereClause)
	}
	return e.traversalUnusedPropertyVariablesForExpressions(ctx, match, expressions)
}

// unusedProperties are the answers of traversalUnusedPropertyVariables for one
// pattern text, by the condition and the items behind it.
type unusedProperties struct {
	mu    sync.Mutex
	known []unusedPropertiesOf
}

type unusedPropertiesOf struct {
	where  string
	items  []returnItem
	unused map[string]bool
}

// unusedPropertyVariablesFor returns the statement's reading for pattern, which
// callers must not change. A cancelled reading is not kept.
func (e *StorageExecutor) unusedPropertyVariablesFor(ctx context.Context, pattern string, match *TraversalMatch, returnItems []returnItem, whereClause string) map[string]bool {
	plan := pipelineClausePlanFor(ctx, pattern)
	if plan == nil {
		return e.traversalUnusedPropertyVariables(ctx, match, returnItems, whereClause)
	}
	kept := plannedAnalysis(ctx, plan, clauseAnalysisUnusedProperties, pattern, func(string) *unusedProperties { return &unusedProperties{} })
	kept.mu.Lock()
	defer kept.mu.Unlock()
	for _, known := range kept.known {
		if known.where == whereClause && slices.Equal(known.items, returnItems) {
			return known.unused
		}
	}
	unused := e.traversalUnusedPropertyVariables(ctx, match, returnItems, whereClause)
	if ctx.Err() == nil && len(kept.known) < 8 {
		kept.known = append(kept.known, unusedPropertiesOf{where: whereClause, items: slices.Clone(returnItems), unused: unused})
	}
	return unused
}

// traversalUnusedPropertyVariablesForTail is the pipeline form of the same
// decision: the MATCH clause materialises every binding as a bare variable, so
// the real property reads live in the read-only clauses after it (readTail) and
// the MATCH's own pushed-down WHERE. A variable is unused when the demand the
// shared owner computes for it is complete and names no property, which is the
// same decision the endpoint reads that follow it are given. A nil readTail
// means the tail is not read-only, so every variable is conservatively treated
// as read, and so is every variable whose demand ctx's cancellation left
// incomplete.
func (e *StorageExecutor) traversalUnusedPropertyVariablesForTail(ctx context.Context, match *TraversalMatch, whereClause string, readTail []pipelineClause) map[string]bool {
	if readTail == nil {
		return nil
	}
	names := make(map[string]struct{}, 4)
	add := func(v string) {
		if v != "" {
			names[v] = struct{}{}
		}
	}
	add(match.StartNode.variable)
	add(match.EndNode.variable)
	add(match.Relationship.Variable)
	for _, seg := range match.Segments {
		add(seg.FromNode.variable)
		add(seg.ToNode.variable)
	}
	if len(names) == 0 {
		return nil
	}
	unused := make(map[string]bool, len(names))
	for name := range names {
		properties, complete := pipelineNodePropertyDemand(ctx, name, whereClause, nil, readTail)
		if complete && len(properties) == 0 {
			unused[name] = true
		}
	}
	if len(unused) == 0 {
		return nil
	}
	return unused
}

// traversalUnusedPropertyVariablesForExpressions returns, for every named node
// variable of match, whether none of expressions reads its properties. A
// statement canceled while the shared scan read expressions has no complete
// verdict, so no variable is reported unused.
func (e *StorageExecutor) traversalUnusedPropertyVariablesForExpressions(ctx context.Context, match *TraversalMatch, expressions []string) map[string]bool {
	names := make(map[string]struct{}, 4)
	add := func(v string) {
		if v != "" {
			names[v] = struct{}{}
		}
	}
	add(match.StartNode.variable)
	add(match.EndNode.variable)
	add(match.Relationship.Variable)
	for _, seg := range match.Segments {
		add(seg.FromNode.variable)
		add(seg.ToNode.variable)
	}
	if len(names) == 0 {
		return nil
	}

	if pipelineConsumersReadWholeVisibleScope(ctx, expressions) {
		// A full-scope callback reads the row, not only its arguments, so no
		// binding this MATCH materialises is header-only-safe while one of the
		// expressions holds such a call.
		return nil
	}

	unused := make(map[string]bool, len(names))
	for name := range names {
		if !slices.ContainsFunc(expressions, func(expression string) bool {
			properties := nodePropertyDemand(ctx, name, expression, nil, nil)
			return properties == nil || len(properties) > 0
		}) {
			unused[name] = true
		}
	}
	if len(unused) == 0 {
		return nil
	}
	return unused
}
