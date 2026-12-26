package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// traversalScanPlan owns the access path after the traversal's bound/seek
// operators have had the opportunity to seed it. Both materializing traversal
// and row production use this decision; row production cannot widen it.
type traversalScanPlan struct {
	access traversalScanAccess
}

type traversalScanAccess uint8

const (
	traversalNodeScan traversalScanAccess = iota
	traversalLabelScan
	traversalTypeScan
	traversalSeededAccess
)

func planTraversalScan(match *TraversalMatch) traversalScanPlan {
	// Node constraints belong to the initial-node candidate owner, including
	// any index it can select. A relationship cursor cannot replace that seed.
	if len(match.StartNode.labels) > 0 || len(match.StartNode.properties) > 0 {
		return traversalScanPlan{access: traversalLabelScan}
	}
	if !match.IsChained && !match.Relationship.VariableLength && match.Relationship.MinHops == 1 && match.Relationship.MaxHops == 1 && len(match.Relationship.Types) > 0 {
		return traversalScanPlan{access: traversalTypeScan}
	}
	return traversalScanPlan{access: traversalNodeScan}
}

// planPipelineTraversalScan preserves the earlier bound, predicate and seek
// owners. Only their unseeded continuation can select a scan plan. The plan's
// access path, rather than the emitter's pattern inspection, chooses a cursor.
func planPipelineTraversalScan(match *TraversalMatch, where string, row pipelineRow) traversalScanPlan {
	if where != "" || len(match.StartNode.properties) > 0 || len(match.EndNode.properties) > 0 || len(match.Relationship.Properties) > 0 {
		return traversalScanPlan{access: traversalSeededAccess}
	}
	for _, variable := range []string{match.StartNode.variable, match.EndNode.variable, match.Relationship.Variable, match.PathVariable} {
		if variable != "" {
			if _, bound := row[variable]; bound {
				return traversalScanPlan{access: traversalSeededAccess}
			}
		}
	}
	plan := planTraversalScan(match)
	// End-label seeds belong to the existing reversed/endpoint planner. Do
	// not substitute a whole-graph edge cursor for a constrained endpoint.
	if plan.access == traversalNodeScan && len(match.EndNode.labels) > 0 {
		return traversalScanPlan{access: traversalSeededAccess}
	}
	return plan
}

// visitEdges streams a whole graph only for a plan with no selective seed.
// Label plans expand adjacency; type alternatives each use their own index.
func (plan traversalScanPlan) visitEdges(ctx context.Context, e *StorageExecutor, match *TraversalMatch, visit func(*storage.Edge, storage.NodeID, storage.NodeID) error) error {
	store := e.getStorage(ctx)
	oriented := func(edge *storage.Edge) error {
		start, startOK := edge.StartIdentity().NodeLookupID(store)
		end, endOK := edge.EndIdentity().NodeLookupID(store)
		if !startOK || !endOK {
			return nil
		}
		if match.Relationship.Direction == "incoming" {
			return visit(edge, end, start)
		}
		if err := visit(edge, start, end); err != nil {
			return err
		}
		if match.Relationship.Direction == "both" && edge.StartNode != edge.EndNode {
			return visit(edge, end, start)
		}
		return nil
	}
	switch plan.access {
	case traversalNodeScan, traversalTypeScan:
		var types []string
		if plan.access == traversalTypeScan {
			types = match.Relationship.Types
		}
		if err := validateEdgeCandidatePopulation(ctx, store, nil, types, nil); err != nil {
			return err
		}
		if len(types) == 0 {
			return storage.StreamEdgesByType(ctx, store, "", oriented)
		}
		for index, kind := range types {
			if containsString(types[:index], kind) {
				continue
			}
			if err := storage.StreamEdgesByType(ctx, store, kind, oriented); err != nil {
				return err
			}
		}
		return nil
	case traversalLabelScan:
		return e.visitPipelineInitialNodeCandidates(ctx, match.StartNode, pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1}, func(node *storage.Node) error {
			if node == nil || !e.pipelineNodeMatchesPattern(ctx, node, match.StartNode) {
				return nil
			}
			lookupID, validSource := node.Identity().NodeLookupID(store)
			if !validSource {
				return nil
			}
			traversal := &TraversalContext{relTypes: match.Relationship.Types, relationshipsNeedOnlyHeaders: traversalRelationshipsNeedOnlyHeaders(ctx, match), cancelCtx: ctx}
			var edges []*storage.Edge
			switch match.Relationship.Direction {
			case "incoming":
				edges = e.traversalEdges(traversal, lookupID, storage.AdjacentIncoming)
			case "both":
				edges = e.traversalEdges(traversal, lookupID, storage.AdjacentBoth)
			default:
				edges = e.traversalEdges(traversal, lookupID, storage.AdjacentOutgoing)
			}
			if err := getExpressionFailure(ctx); err != nil {
				return err
			}
			for _, edge := range edges {
				if err := ctx.Err(); err != nil {
					return err
				}
				start, startOK := edge.StartIdentity().NodeLookupID(store)
				end, endOK := edge.EndIdentity().NodeLookupID(store)
				if !startOK || !endOK {
					continue
				}
				if match.Relationship.Direction == "incoming" || (match.Relationship.Direction == "both" && edge.StartIdentity() != node.Identity()) {
					start, end = end, start
				}
				if err := visit(edge, start, end); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return nil
}

// scanPropertyEquality accepts a direct property, optionally with a
// constant default, compared with a literal, a parameter or a value that an
// earlier clause may have bound. Classify both operands before evaluating
// anything. A producer, expression that can fail, or reference to a later
// match must remain on the joined row.
type scanPropertyEquality struct {
	key      string
	value    string
	fallback *rowOperand
}

func parseScanPropertyEquality(where, variable string) (scanPropertyEquality, bool) {
	operands, operators, ok := splitComparisonChain(unwrapOuterParens(where))
	if !ok || len(operators) != 1 || operators[0] != "=" {
		return scanPropertyEquality{}, false
	}
	var eq scanPropertyEquality
	for _, side := range operands {
		var call functionCallFacts
		wrapped := inspectFunctionCall(strings.TrimSpace(side), namedFunctionCall, "coalesce", &call)
		if wrapped {
			args := splitTopLevelComma(call.inner)
			if len(args) != 2 {
				return scanPropertyEquality{}, false
			}
			fallback, ok := parseRowOperand(args[1], rowOperandSimple)
			if !ok || fallback.kind != rowOperandLiteral {
				return scanPropertyEquality{}, false
			}
			eq.fallback = &fallback
			side = args[0]
		}
		op, ok := parseRowOperand(side, rowOperandSimple)
		if !ok {
			return scanPropertyEquality{}, false
		}
		switch {
		case op.directProperty && op.variable == variable:
			eq.key = op.chain
		case !wrapped:
			eq.value = side
		default:
			return scanPropertyEquality{}, false
		}
	}
	return eq, eq.key != "" && eq.value != ""
}

// requiredStoredValue is the one answer to which stored value condition demands of
// every node it holds for: ok only for an equality of a stored property with a value
// that is the same for the whole read. An absent or invisible property can match
// through its default, so the default must not satisfy the equality itself.
func (e *StorageExecutor) requiredStoredValue(ctx context.Context, variable, condition string) (property string, value any, ok bool) {
	eq, equality := parseScanPropertyEquality(condition, variable)
	if !equality || computedNodeProperty(eq.key) {
		return "", nil, false
	}
	value, constant := e.indexSeekConstant(ctx, eq.value)
	if !constant || eq.fallback != nil && cypherEquality(eq.fallback.literal, value) != false {
		return "", nil, false
	}
	return eq.key, value, true
}

// requiredLabelEquality lets a labelled scan skip a node by the bytes of a string.
// The original WHERE still checks every row admitted by storage.
func (e *StorageExecutor) requiredLabelEquality(ctx context.Context, variable, where string) map[string]any {
	property, value, _ := e.requiredStoredValue(ctx, variable, where)
	if text, isString := value.(string); isString {
		return map[string]any{property: text}
	}
	return nil
}

// startNodePredicate is the WHERE of a traversal when it can reject a start node
// before its relationships are read, and nil otherwise.
func startNodePredicate(nodePattern nodePatternInfo, whereClause string) *preparedRowPredicate {
	if strings.TrimSpace(nodePattern.variable) == "" || strings.TrimSpace(whereClause) == "" {
		return nil
	}
	// Variable references alone do not establish a start-node predicate:
	// graph predicates and producers can reference only the start variable,
	// but must run once per matched row, never during seed pruning as well.
	// The shared complete plan admits only simple, side-effect-free operands.
	plan := planRowPredicate(whereClause)
	if plan == nil || !plan.complete {
		eq, ok := parseScanPropertyEquality(whereClause, nodePattern.variable)
		if len(nodePattern.labels) == 0 || !ok || eq.fallback == nil {
			return nil
		}
	}
	if !forEachSemanticExpressionReference(whereClause, func(variable, _ string, _ bool, _ int) bool {
		return variable == nodePattern.variable
	}) {
		return nil
	}
	return prepareRowPredicate(whereClause)
}

// tryCollectNodesFromStartPropertyScan applies start-node predicate pruning for
// traversal patterns without requiring an index. It only handles simple predicates
// on the traversal start variable:
//   - <startVar>.<prop> = <value>
//   - <startVar>.<prop> IS NOT NULL
//   - coalesce(<startVar>.<prop>, <literal>) = <value>
func (e *StorageExecutor) tryCollectNodesFromStartPropertyScan(ctx context.Context, nodePattern nodePatternInfo, whereClause string) ([]*storage.Node, bool, error) {
	condition := startNodeConditionOf(ctx, nodePattern, whereClause)
	if condition == nil {
		return nil, false, nil
	}
	var filtered []*storage.Node
	visit := func(node *storage.Node) error {
		refused, err := condition.refuses(e, node)
		if err == nil && !refused {
			filtered = append(filtered, node)
		}
		return err
	}
	// Stream the label so rejected nodes are never retained as traversal
	// seeds. Preserve prefetched batches and unlabelled equality hints.
	hint := pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1}
	if len(nodePattern.labels) > 0 && len(nodePattern.properties) == 0 {
		err := e.visitPipelineInitialNodeCandidates(ctx, nodePattern, hint, visit)
		return filtered, true, err
	}
	nodes, _, err := e.collectPipelineInitialNodeCandidates(ctx, nodePattern, whereClause, hint)
	if err != nil {
		return nil, true, err
	}
	filtered = nodes[:0]
	err = visitNodeList(nodes, visit)
	return filtered, true, err
}
