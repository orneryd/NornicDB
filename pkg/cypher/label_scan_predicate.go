package cypher

import (
	"context"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// canPushNodePredicate preserves query visibility and mutation dependencies
// when a rejected candidate could affect a write or a read observation.
func (e *StorageExecutor) canPushNodePredicate(ctx context.Context, store storage.Engine) bool {
	if engine := e.propertyViewEngine(); engine != nil && (engine.IsDecayEnabled() || engine.HasManualSuppressions()) {
		return false
	}
	wrapper, native := nativeTransactionView(store)
	if !native || wrapper.tx == nil {
		return storage.SupportsFilteredSelection(auth.GraphSource(store))
	}
	if !wrapper.tx.MutationReadsTracked() {
		return true
	}
	// An explicit snapshot has to hand out the candidates a statement
	// could depend on. Storage can then verify the reads that the row
	// consumer could not establish as unrelated to the write.
	scope := storage.MutationReadScopeOf(ctx)
	return scope != nil && (scope.After || wrapper.owner == nil && scope.Candidates && !scope.Weighs)
}

// labelScanPredicateKeys identifies predicates that only read ordinary stored
// properties and bound scalar values. Storage may evaluate the hint more than
// once, so predicates that can draw a new value or observe graph state stay
// with the row evaluator.
func labelScanPredicateKeys(ctx context.Context, variable, where string) []string {
	plan := planLabelScanPredicate(ctx, where)
	if plan == nil || !plan.complete || variable == "" {
		return nil
	}
	params := getParamsFromContext(ctx)
	var keys []string
	operandOK := func(operand *rowOperand) bool {
		if operand.compiled != nil {
			return false
		}
		switch operand.kind {
		case rowOperandLiteral:
			return labelScanScalar(operand.literal)
		case rowOperandParameter:
			value, ok := params[operand.variable[1:]]
			return ok && labelScanScalar(value)
		case rowOperandPropertyChain:
			if operand.variable != variable || !operand.directProperty || computedNodeProperty(operand.chain) {
				return false
			}
			keys = append(keys, operand.chain)
			return true
		default:
			return false
		}
	}
	var canProject func(*rowPredicatePart) bool
	canProject = func(part *rowPredicatePart) bool {
		switch part.kind {
		case rowPredicateComparison, rowPredicateString:
			return operandOK(&part.left) && operandOK(&part.right)
		case rowPredicateIsNull, rowPredicateIsNotNull:
			return operandOK(&part.left)
		case rowPredicateAnd, rowPredicateOr, rowPredicateNot:
			for i := range part.parts {
				if !canProject(&part.parts[i]) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !canProject(&plan.root) || len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func labelScanScalar(value interface{}) bool {
	switch value.(type) {
	case nil, string, bool:
		return true
	}
	_, numeric := strictNumericValue(value)
	return numeric
}

// Regex stays a text expression in the general row planner. For a fixed,
// valid pattern we can test it as a string predicate during the scan.
// Never mutate the shared row plan or pre-evaluate a dynamic expression.
func planLabelScanPredicate(ctx context.Context, where string) *rowPredicatePlan {
	plan := planRowPredicate(where)
	if plan != nil && plan.complete {
		return plan
	}
	if !strings.Contains(where, "=~") {
		return nil
	}
	root := rowPredicatePart{kind: rowPredicateText, text: where}
	if plan != nil {
		root = plan.root
	}
	var prepare func(*rowPredicatePart) bool
	prepare = func(part *rowPredicatePart) bool {
		if part.complete() {
			return true
		}
		if part.kind == rowPredicateAnd || part.kind == rowPredicateOr {
			part.parts = slices.Clone(part.parts)
			for i := range part.parts {
				if !prepare(&part.parts[i]) {
					return false
				}
			}
			return true
		}
		left, right, ok := splitByOperatorOutsideCase(part.text, "=~", false, true)
		if !ok {
			return false
		}
		lhs, ok := parseRowOperand(left, rowOperandSimple)
		if !ok || lhs.kind != rowOperandPropertyChain {
			return false
		}
		rhs, ok := parseRowOperand(right, rowOperandSimple)
		if !ok {
			return false
		}
		var value any
		switch rhs.kind {
		case rowOperandLiteral:
			value = rhs.literal
		case rowOperandParameter:
			value = getParamsFromContext(ctx)[rhs.variable[1:]]
		default:
			return false
		}
		pattern, ok := value.(string)
		if !ok {
			return false
		}
		re, err := GetCachedRegex(anchoredRegexPattern(pattern))
		if err != nil {
			return false
		}
		*part = rowPredicatePart{kind: rowPredicateString, left: lhs, right: rhs, stringPredicate: func(text, _ string) bool { return re.MatchString(text) }}
		return true
	}
	if !prepare(&root) {
		return nil
	}
	return &rowPredicatePlan{root: root, complete: true}
}

// Label and indexed candidate reads use the same property projection and
// the same conservative scalar admission. Their row admission remains final.
func (e *StorageExecutor) candidateFilterOptions(ctx context.Context, whereVariable, whereClause string, projection, predicateKeys []string, required map[string]any) storage.StreamNodesOptions {
	keys := append(make([]string, 0, len(required)+len(predicateKeys)), predicateKeys...)
	var stringEquals map[string]string
	for key, value := range required {
		keys = append(keys, key)
		if text, ok := value.(string); ok {
			if stringEquals == nil {
				stringEquals = make(map[string]string, len(required))
			}
			stringEquals[key] = text
		}
	}
	var predicate *rowPredicatePlan
	if len(predicateKeys) > 0 {
		predicate = planLabelScanPredicate(ctx, whereClause)
	}
	params := getParamsFromContext(ctx)
	opts := storage.StreamNodesOptions{
		ApplyDecayFilter:       true,
		ParallelPropertyFilter: predicate != nil,
		PropertyFilter: func(props map[string]interface{}) bool {
			node := storage.Node{Properties: props}
			if !nodePropertiesMatch(&node, required) {
				return false
			}
			if predicate == nil {
				return true
			}
			for _, key := range predicateKeys {
				if !labelScanScalar(props[key]) {
					return true // The row evaluator handles values outside this hint.
				}
			}
			value, err := e.rowPredicatePartValue(ctx, &predicate.root, compiledRowScope{
				nodes: binding{whereVariable: &node}, parameters: params,
			}, nil)
			if err != nil {
				return true // Only the delivered row may report an expression error.
			}
			holds, _ := value.(bool)
			return holds
		},
		PropertyStringEquals: stringEquals,
	}
	if projection != nil {
		opts.Projection = scanProjectionWithRequired(projection, keys)
		if predicate != nil {
			opts.PropertyFilterProjection = scanProjectionWithRequired(nil, keys)
		}
	} else {
		// The row is the whole node, so name the properties the filter
		// reads: the scan settles it on those and skips a node it rejects
		// before decoding the rest of that node's body (#1682). A store may
		// ignore the hint; collect still tests every node it receives.
		opts.PropertyFilterProjection = scanProjectionWithRequired(nil, keys)
	}

	return opts
}
