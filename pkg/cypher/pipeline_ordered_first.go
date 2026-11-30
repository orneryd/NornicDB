package cypher

import (
	"context"
	"maps"
	"strings"

	"github.com/orneryd/nornicdb/internal/cyphertext"
)

// orderedFirstProjection recognizes a simple ORDER BY followed by grouped
// collect(property)[0]. More general aggregate expressions keep their normal
// ORDER BY and aggregation operators.
type orderedFirstProjection struct {
	projection pipelineRowWith
	terms      []orderByTerm
	keys       []string
	argument   string
}

func compileOrderedFirstProjection(ctx context.Context, ordered, aggregate pipelineClause) (orderedFirstProjection, bool) {
	if ordered.kind != pipelineClauseWith || aggregate.kind != pipelineClauseWith ||
		ordered.embeddingCandidate != "" || aggregate.embeddingCandidate != "" {
		return orderedFirstProjection{}, false
	}
	for _, modifier := range []string{"WHERE", "SKIP", "LIMIT"} {
		if topLevelKeywordIndex(ctx, ordered.text, modifier) >= 0 || topLevelKeywordIndex(ctx, aggregate.text, modifier) >= 0 {
			return orderedFirstProjection{}, false
		}
	}
	if startsWithDistinct(pipelineClauseBody(ordered.text, "WITH")) || startsWithDistinct(pipelineClauseBody(aggregate.text, "WITH")) ||
		topLevelKeywordIndex(ctx, aggregate.text, "ORDER BY") >= 0 {
		return orderedFirstProjection{}, false
	}
	projection := pipelineRowWith{clause: ordered.text}
	items := projectionItemsFromSyntax(ordered.syntax)
	columns := make(map[string]bool, len(items))
	for _, column := range items {
		if column.star || !plainOrderedFirstName(column.expression) || column.expression != column.alias {
			return orderedFirstProjection{}, false
		}
		columns[column.alias] = true
		projection.projections = append(projection.projections, pipelineRowProjection{expression: column.expression, alias: column.alias, expressionStart: -1})
	}
	terms := parseOrderByTerms(ctx, ordered.text)
	if len(terms) == 0 {
		return orderedFirstProjection{}, false
	}
	for _, term := range terms {
		if !orderedFirstBinding(term.column, columns) {
			return orderedFirstProjection{}, false
		}
	}

	plan := orderedFirstProjection{projection: projection, terms: terms}
	for _, item := range projectionItemsFromSyntax(aggregate.syntax) {
		if !item.star && columns[item.expression] {
			plan.keys = append(plan.keys, item.expression)
			continue
		}
		spans := findAggregateSpans(item.expression)
		if item.star || plan.argument != "" || len(spans) != 1 || spans[0].start != 0 ||
			stripExpressionWhitespace(item.expression[spans[0].end:]) != "[0]" {
			return orderedFirstProjection{}, false
		}
		name, argument, distinct, ok := parsePipelineAggregate(item.expression[:spans[0].end])
		if !ok || name != "collect" || distinct || !orderedFirstBinding(argument, columns) {
			return orderedFirstProjection{}, false
		}
		plan.argument = argument
	}
	return plan, len(plan.keys) > 0 && plan.argument != ""
}

func plainOrderedFirstName(expression string) bool {
	name, ok := cyphertext.ScanIdentifier(expression, 0)
	return ok && name.End == len(expression) && name.Value == expression
}

func orderedFirstBinding(expression string, columns map[string]bool) bool {
	name, property, hasProperty := strings.Cut(expression, ".")
	return columns[name] && (!hasProperty || plainOrderedFirstName(property))
}

type orderedFirstRow struct {
	row      pipelineRow
	keys     []interface{}
	sequence int
	charged  int64
}

func (r *orderedFirstRow) retain(row pipelineRow, keys []interface{}, sequence int, memory *memoryAccount, estimator *rowEstimator) bool {
	if memory.scope != nil {
		estimate := estimator.bytes(row) + int64(len(keys))*valueSlotBytes
		if estimate > r.charged {
			if err := memory.grow(estimate - r.charged); err != nil {
				return false
			}
			r.charged = estimate
		}
	}
	if r.row == nil {
		r.row = make(pipelineRow, len(row))
		r.keys = make([]interface{}, len(keys))
	}
	maps.Copy(r.row, row)
	copy(r.keys, keys)
	r.sequence = sequence
	return true
}

type orderedFirstGroup struct {
	first, nonNull orderedFirstRow
}

func (e *StorageExecutor) pipelineOrderedFirstSource(ctx context.Context, input pipelineRowSource, plan orderedFirstProjection) pipelineRowSource {
	return func(yield func(pipelineRow) bool) bool {
		memory := memoryAccount{scope: memoryScopeFromContext(ctx)}
		defer memory.close()
		estimator := rowEstimator{known: memory.scope.knownLists()}
		var grouping cypherValueIndex
		groups := make([]*orderedFirstGroup, 0)
		groupValues := make([]interface{}, len(plan.keys))
		keys := make([]interface{}, len(plan.terms))
		sequence := 0
		valid := true
		completed := e.pipelineWithRowSource(ctx, input, plan.projection)(func(row pipelineRow) bool {
			for i, key := range plan.keys {
				groupValues[i] = row[key]
			}
			position, exists := grouping.addTupleByContract(groupValues, cypherEquivalenceContract)
			if !exists {
				if err := memory.growTuple(groupValues, aggregateStateBytes); err != nil {
					valid = false
					return false
				}
				groups = append(groups, &orderedFirstGroup{})
			}
			group := groups[position]
			for i, term := range plan.terms {
				value, ok := e.evaluateRowExpressionWithContext(ctx, term.column, row)
				if !ok {
					valid = false
					return false
				}
				keys[i] = value
			}
			value, ok := e.evaluateRowExpressionWithContext(ctx, plan.argument, row)
			if !ok {
				valid = false
				return false
			}
			sequence++
			if !exists || comparePipelineOrderKeys(keys, group.first.keys, plan.terms) < 0 {
				if !group.first.retain(row, keys, sequence, &memory, &estimator) {
					valid = false
					return false
				}
			}
			if value != nil && (group.nonNull.row == nil || comparePipelineOrderKeys(keys, group.nonNull.keys, plan.terms) < 0) {
				if !group.nonNull.retain(row, keys, sequence, &memory, &estimator) {
					valid = false
					return false
				}
			}
			return true
		})
		if !completed || !valid {
			return false
		}
		// Group output order and the concrete values of equal grouping keys
		// follow each group's earliest row in the original stable sort.
		sorter := inPlaceStableSort{
			less: func(i, j int) bool {
				first, second := &groups[i].first, &groups[j].first
				if result := comparePipelineOrderKeys(first.keys, second.keys, plan.terms); result != 0 {
					return result < 0
				}
				return first.sequence < second.sequence
			},
			swap: func(i, j int) { groups[i], groups[j] = groups[j], groups[i] },
			check: func() bool {
				if err := ctx.Err(); err != nil {
					recordExpressionFailure(ctx, err)
					return false
				}
				return true
			},
			budget: pipelineMaterializedCancelCheck,
		}
		if !sorter.stable(len(groups)) {
			return false
		}
		for _, group := range groups {
			if err := ctx.Err(); err != nil {
				recordExpressionFailure(ctx, err)
				return false
			}
			if !yield(group.first.row) {
				break
			}
			if group.nonNull.row != nil && group.nonNull.sequence != group.first.sequence && !yield(group.nonNull.row) {
				break
			}
		}
		return true
	}
}
