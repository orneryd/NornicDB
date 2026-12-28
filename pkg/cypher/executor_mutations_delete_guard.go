package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// collectDeleteMutationTargets walks matchResult.Rows and classifies every
// projected value into either a node or relationship delete target,
// deduplicating repeats across rows. It performs no storage mutation --
// this is the "collect" phase of DELETE's collect -> validate -> apply
// pipeline (see validateNoResidualRelationships), which must complete
// before any validation or mutation so a multi-row, multi-variable DELETE
// (e.g. "DELETE a, r") can be judged as a whole statement.
func collectDeleteMutationTargets(store storage.Engine, matchResult *ExecuteResult) (nodeIDs []storage.NodeID, edgeIDs []storage.EdgeID) {
	seenNodes := make(map[string]struct{}, len(matchResult.Rows))
	seenEdges := make(map[string]struct{}, len(matchResult.Rows))
	nodeIDs = make([]storage.NodeID, 0, len(matchResult.Rows))
	edgeIDs = make([]storage.EdgeID, 0, len(matchResult.Rows))

	for _, row := range matchResult.Rows {
		for _, val := range row {
			collectDeleteTargetValue(store, val, seenNodes, seenEdges, &nodeIDs, &edgeIDs)
		}
	}

	return nodeIDs, edgeIDs
}

func collectDeleteTargetValue(store storage.Engine, value interface{}, seenNodes, seenEdges map[string]struct{}, nodeIDs *[]storage.NodeID, edgeIDs *[]storage.EdgeID) {
	target := classifyDeleteTargetValue(value)
	switch entity := value.(type) {
	case *storage.Node:
		if entity != nil {
			id, ok := entity.Identity().NodeLookupID(store)
			if !ok {
				return
			}
			target.nodeID = id
		}
	case *storage.Edge:
		if entity != nil {
			id, ok := entity.Identity().LookupID(store, "5")
			if !ok {
				return
			}
			target.edgeID = storage.EdgeID(id)
		}
	}
	switch target.kind {
	case deleteProjectionRelationship:
		key := string(target.edgeID)
		if _, seen := seenEdges[key]; !seen {
			seenEdges[key] = struct{}{}
			*edgeIDs = append(*edgeIDs, target.edgeID)
		}
		return
	case deleteProjectionNode:
		key := string(target.nodeID)
		if _, seen := seenNodes[key]; !seen {
			seenNodes[key] = struct{}{}
			*nodeIDs = append(*nodeIDs, target.nodeID)
		}
		return
	}

	switch typed := value.(type) {
	case PathResult:
		for _, node := range typed.Nodes {
			if isRelationshipDescriptor(node) {
				id, _ := storage.ParseEdgeEndpointID(node.ID)
				collectDeleteTargetValue(store, &storage.Edge{ID: id, Database: node.RuntimeMetadata().Database}, seenNodes, seenEdges, nodeIDs, edgeIDs)
				continue
			}
			collectDeleteTargetValue(store, node, seenNodes, seenEdges, nodeIDs, edgeIDs)
		}
		for _, edge := range typed.Relationships {
			collectDeleteTargetValue(store, edge, seenNodes, seenEdges, nodeIDs, edgeIDs)
		}
	case *PathResult:
		if typed != nil {
			collectDeleteTargetValue(store, *typed, seenNodes, seenEdges, nodeIDs, edgeIDs)
		}
	case []interface{}:
		for _, item := range typed {
			collectDeleteTargetValue(store, item, seenNodes, seenEdges, nodeIDs, edgeIDs)
		}
	case map[string]interface{}:
		if path, ok := typed["_pathResult"]; ok {
			collectDeleteTargetValue(store, path, seenNodes, seenEdges, nodeIDs, edgeIDs)
			return
		}
		for _, item := range typed {
			collectDeleteTargetValue(store, item, seenNodes, seenEdges, nodeIDs, edgeIDs)
		}
	}
}

func isDeleteTargetValue(value interface{}) bool {
	// Marker keys in an ordinary Cypher map are user data, not authority to
	// delete an entity. Only the evaluator's actual PathResult carrier is a
	// map-shaped DELETE value; legacy projection classification stays private.
	if object, isMap := value.(map[string]interface{}); isMap {
		_, isPath := cypherPathResultOf(value, object, true)
		return isPath
	}
	if value == nil || classifyDeleteTargetValue(value).kind != deleteProjectionUnknown {
		return true
	}
	switch typed := value.(type) {
	case PathResult:
		return true
	case *PathResult:
		return typed != nil
	case []interface{}:
		for _, item := range typed {
			if !isDeleteTargetValue(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func hasTopLevelDeleteLabelQualifier(expression string) bool {
	expression = strings.TrimSpace(expression)
	depth := 0
	for index := 0; index < len(expression); index++ {
		if end, quoted := skipCypherLexicalToken(expression, index); quoted {
			index = end - 1
			continue
		}
		character := expression[index]
		switch character {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
		case ':':
			if depth == 0 {
				return true
			}
		}
	}
	return false
}

func addPipelinePatternBindings(ctx context.Context, executor *StorageExecutor, scope map[string]struct{}, clause, keyword string) {
	// A correlated body replays the same clause for every outer row. Its
	// bindings depend only on the text, not on the row's values. Keep the
	// ordinary and canceled paths on the existing reader, and never publish a
	// partial analysis from a canceled context into the plan.
	if ctx.Err() == nil {
		if plan := pipelineClausePlanFor(ctx, clause); plan != nil {
			for variable := range plannedAnalysis(ctx, plan, patternBindingsAnalysis(keyword), clause, func(text string) map[string]struct{} {
				parsed := make(map[string]struct{})
				readPipelinePatternBindings(ctx, executor, parsed, text, keyword)
				return parsed
			}) {
				scope[variable] = struct{}{}
			}
			return
		}
	}
	readPipelinePatternBindings(ctx, executor, scope, clause, keyword)
}

func patternBindingsAnalysis(keyword string) pipelineClauseAnalysis {
	switch keyword {
	case "OPTIONAL MATCH":
		return clauseAnalysisPatternBindingsOptionalMatch
	case "CREATE":
		return clauseAnalysisPatternBindingsCreate
	case "MERGE":
		return clauseAnalysisPatternBindingsMerge
	}
	return clauseAnalysisPatternBindingsMatch
}

func readPipelinePatternBindings(ctx context.Context, executor *StorageExecutor, scope map[string]struct{}, clause, keyword string) {
	var pattern string
	if keyword == "MERGE" {
		pattern = mergeActionsFor(ctx, clause).pattern
	} else {
		pattern = pipelineClauseBody(clause, keyword)
	}
	if where := findKeywordIndexInContext(ctx, pattern, "WHERE"); where >= 0 {
		pattern = strings.TrimSpace(pattern[:where])
	}
	for _, variable := range executor.extractVariableNamesFromPattern(ctx, pattern) {
		if variable != "" {
			scope[variable] = struct{}{}
		}
	}
	for _, variable := range extractRelationshipVariables(pattern) {
		if variable != "" {
			scope[variable] = struct{}{}
		}
	}
	if variable := extractPathAssignmentVariable(pattern); variable != "" {
		scope[variable] = struct{}{}
	}
}

func extractPathAssignmentVariable(pattern string) string {
	if equals := strings.Index(pattern, "="); equals > 0 {
		candidate := strings.TrimSpace(pattern[:equals])
		right := strings.TrimSpace(pattern[equals+1:])
		if isPatternVariableName(candidate) && (strings.HasPrefix(right, "(") || strings.HasPrefix(right, "[") ||
			matchFuncStartAndSuffix(right, "shortestpath") ||
			matchFuncStartAndSuffix(right, "allshortestpaths")) {
			return normalizeProjectionColumnName(candidate)
		}
	}
	return ""
}

func appendUniquePipelineBinding(bindings []string, binding string) []string {
	for _, existing := range bindings {
		if existing == binding {
			return bindings
		}
	}
	return append(bindings, binding)
}

// validateNoResidualRelationships enforces openCypher/Neo4j DELETE
// semantics: a non-DETACH DELETE of a node that still has relationships is
// an error, not a silent cascade. NornicDB's storage layer
// (BadgerEngine.DeleteNode) cascades every adjacent edge unconditionally,
// so without this check a plain "DELETE n" on a connected node quietly
// deleted its edges too, violating Cypher's connected-node constraint.
//
// This must run BEFORE any node or edge in the plan is mutated: validating
// mid-apply would let a multi-row DELETE partially commit before a later
// row is found to violate the constraint, breaking statement atomicity.
//
// An edge attached to a candidate node does not count as residual if the
// same statement is also deleting that edge (e.g.
// "MATCH (a)-[r]->(b) DELETE a, r"); edgeIDs holds every edge this
// statement is about to remove, so those are subtracted before the check.
//
// The check is a bulk read that runs before the statement is accepted, so it
// carries the request's own context: a canceled or expired request stops the
// read and fails the statement instead of running it to completion.
func validateNoResidualRelationships(ctx context.Context, store storage.Engine, nodeIDs []storage.NodeID, edgeIDs []storage.EdgeID) error {
	beingDeleted := deletingEdgeSet(edgeIDs)
	for _, nodeID := range nodeIDs {
		connected, err := nodeHasResidualRelationships(ctx, store, nodeID, beingDeleted)
		if err != nil {
			return err
		}
		if connected {
			return residualRelationshipDeleteError(nodeID)
		}
	}
	return nil
}

// connectedDeleteTargets returns the nodes of nodeIDs that relationships
// other than edgeIDs (this DELETE's own) still connect: a non-DETACH DELETE
// deletes them for now, and the transaction's commit fails unless a later
// clause deletes those relationships, as in Neo4j
// (storage.ConnectedNodeDeleter).
func connectedDeleteTargets(ctx context.Context, store storage.Engine, nodeIDs []storage.NodeID, edgeIDs []storage.EdgeID) (map[storage.NodeID]struct{}, error) {
	beingDeleted := deletingEdgeSet(edgeIDs)
	var connected map[storage.NodeID]struct{}
	for _, nodeID := range nodeIDs {
		residual, err := nodeHasResidualRelationships(ctx, store, nodeID, beingDeleted)
		if err != nil {
			return nil, err
		}
		if residual {
			if connected == nil {
				connected = make(map[storage.NodeID]struct{})
			}
			connected[nodeID] = struct{}{}
		}
	}
	return connected, nil
}

func deletingEdgeSet(edgeIDs []storage.EdgeID) map[storage.EdgeID]struct{} {
	beingDeleted := make(map[storage.EdgeID]struct{}, len(edgeIDs))
	for _, id := range edgeIDs {
		beingDeleted[id] = struct{}{}
	}
	return beingDeleted
}

// nodeHasResidualRelationships reports whether a relationship other than
// those beingDeleted connects nodeID (connectingRelationships).
func nodeHasResidualRelationships(ctx context.Context, store storage.Engine, nodeID storage.NodeID, beingDeleted map[storage.EdgeID]struct{}) (bool, error) {
	connecting, err := connectingRelationships(ctx, store, nodeID)
	if err != nil {
		return false, err
	}
	for _, edge := range connecting {
		if _, deleting := beingDeleted[deleteEdgeLookupID(store, edge)]; !deleting {
			return true, nil
		}
	}
	return false, nil
}

// profileKindIncidentRelationshipSeek names the relationships-connected-to-a-node
// read a DELETE performs: the incidence read that keeps a non-DETACH DELETE
// from removing a connected node and that DETACH DELETE removes with it.
const profileKindIncidentRelationshipSeek = "IncidentRelationshipSeek"

// connectingRelationships returns the relationships that connect nodeID for
// a DELETE: those DETACH DELETE removes with the node, and those that keep a
// non-DETACH DELETE from removing it. A store that lists the relationships the
// visibility layer hides (storage.IncidentEdgeLister: a transaction) lists
// them too, since the node's delete removes them all the same; without them a
// non-DETACH DELETE removed a node whose only relationships were hidden, as
// in Neo4j it fails with DeleteConnectedNode for any relationship. Stores run
// without a transaction (composite and remote databases) list what their
// reads return. Both routes are bulk reads the statement runs before it is
// accepted, so ctx is the request's: the caller's cancellation stops the list
// (native or fallback) rather than being replaced by a background lifetime.
func connectingRelationships(ctx context.Context, store storage.Engine, nodeID storage.NodeID) ([]*storage.Edge, error) {
	var (
		edges []*storage.Edge
		err   error
	)
	if lister, ok := store.(storage.IncidentEdgeLister); ok {
		edges, err = lister.IncidentEdges(ctx, nodeID)
	} else {
		edges, err = undirectedIncidentEdges(ctx, store, storage.AdjacentEdgeRead{Node: nodeID})
	}
	if err != nil {
		return edges, err
	}
	// The incidence read is the acquisition itself, so it is reported here:
	// every relationship it listed is one entity read and one row, counted
	// before the residual check narrows them, and a read that failed listed
	// nothing.
	queryprofile.EntityPopulation(ctx, profileKindIncidentRelationshipSeek, "", edges)
	return edges, nil
}

// residualRelationshipDeleteError builds the error returned when a
// non-DETACH DELETE targets a node that still has relationships. The
// wording mirrors Neo4j's own "still has relationships" DELETE error so
// clients that pattern-match on that message keep working against
// NornicDB.
func residualRelationshipDeleteError(nodeID storage.NodeID) error {
	message := localization.CypherTransactionsDeleteResidualRelationships(string(nodeID))
	return &classifiedCypherError{
		cause:  localizedError(message, nil),
		code:   "Neo.ClientError.Schema.ConstraintValidationFailed",
		detail: "DeleteConnectedNode",
	}
}

// staticDeleteTargetTypeError keeps known non-entity values as compile-time
// errors, while widened UNWIND map elements remain runtime checks. Strings
// and lists retain the existing NornicDB DELETE extensions.
func staticDeleteTargetTypeError(ctx context.Context, clause string, scope staticTypeScope) error {
	targets, _, _ := deleteClauseTargets(clause)
	// Undefined targets retain the existing DELETE scope error owner.
	scope.complete = false
	checker := staticOperatorChecker{scope: scope}
	for _, target := range targets {
		operand, err := checker.check(ctx, strings.TrimSpace(target))
		if err != nil {
			return err
		}
		// A string target is NornicDB's DELETE-by-id extension, and a list
		// deletes its elements: reject a target none of whose types is one.
		if operand.excludes(isDeleteTargetTypeName) {
			return typeNameMismatchError("Node, Path or Relationship", operand.typeName())
		}
	}
	return nil
}

// orderedRelationshipDeletes visits links before the relationships they
// reference. DETACH also follows links on incident relationships of a node.
// A plain DELETE may only visit another explicitly requested target.
func orderedRelationshipDeletes(ctx context.Context, store storage.Engine, nodes []storage.NodeID, roots []storage.EdgeID, detach bool) ([]storage.EdgeID, error) {
	// In a node-only database, the native cascade already covers every
	// incident edge. Publication still checks for links added by a peer.
	if w, ok := nativeTransactionView(store); ok && w.tx != nil && !w.tx.MayHaveRelationshipEndpoints(w.namespace) {
		return roots, nil
	}
	var requested map[storage.EdgeID]struct{}
	if !detach {
		requested = deletingEdgeSet(roots)
	}
	// Map membership records traversal. Its value records scheduling. An
	// edge encountered first on a node needs no explicit delete until a
	// second route finds it as a dependency of another relationship.
	visited := make(map[storage.EdgeID]bool, len(roots))
	ordered := make([]storage.EdgeID, 0, len(roots))
	var visit func(storage.EdgeID, bool) error
	visit = func(id storage.EdgeID, explicit bool) error {
		if _, seen := visited[id]; !seen {
			visited[id] = false
			links, err := connectingRelationships(ctx, store, storage.EdgeEndpointID(id))
			if err != nil {
				return err
			}
			for _, link := range links {
				ref := deleteEdgeLookupID(store, link)
				if _, selected := requested[ref]; ref == id || !detach && !selected {
					continue
				}
				if err := visit(ref, true); err != nil {
					return err
				}
			}
		}
		if explicit && !visited[id] {
			ordered = append(ordered, id)
			visited[id] = true
		}
		return nil
	}
	for _, id := range roots {
		if err := visit(id, true); err != nil {
			return nil, err
		}
	}
	if detach {
		for _, node := range nodes {
			incident, err := connectingRelationships(ctx, store, node)
			if err != nil {
				return nil, err
			}
			for _, edge := range incident {
				if err := visit(deleteEdgeLookupID(store, edge), false); err != nil {
					return nil, err
				}
			}
		}
	}
	return ordered, nil
}
