package cypher

import (
	"context"
	"strings"
)

// matchClauseShape is what the MATCH operators read from their clause's text:
// where its WHERE starts, its pattern parts, and the features that select an
// operator. A MATCH behind another clause, or in a subquery that runs for each
// row, dispatches again for every run; the statement's clause plans keep this
// reading, and the operators share the one they are handed.
type matchClauseShape struct {
	// clause is the clause as the operators run it, without a REPEATABLE
	// ELEMENTS marker, which repeatable reports.
	clause     string
	repeatable bool
	body       string // after MATCH
	pattern    string // body before its WHERE
	where      string // the condition as written
	condition  string // the condition with canonical whitespace
	parts      []string
	// variables are the node variables a row may already bind.
	variables []string

	shortest, quantified bool
	// edgeEndpoints reports a pattern with a relationship as an endpoint, [r].
	edgeEndpoints bool
	// product is a body of several patterns; prefixedPath one whose earlier
	// parts are single nodes and whose last is a named path.
	product, prefixedPath bool
	// relationship reports a relationship in the pattern, anonymousNode a
	// pattern that is one node without a variable.
	relationship, anonymousNode bool
	// relationshipList is the variable of a variable-length relationship.
	relationshipList string
	pathVariable     string
	// singleNode is a pattern of one node: nodePattern without a path
	// assignment, and its variable and labels.
	singleNode  bool
	nodePattern string
	node        nodePatternInfo

	traversal lazyReading[*TraversalMatch]
	names     lazyReading[*traversalNames]
	several   lazyReading[*matchProductShape]
	join      lazyReading[*nodeJoinShape]
}

// traversalNames are the variables that a relationship pattern binds, the path's
// among them.
type traversalNames struct {
	variables []string
	path      string
}

// traversalNames returns the names of the pattern, which callers only read.
func (s *matchClauseShape) traversalNames(ctx context.Context) *traversalNames {
	return s.names.get(ctx, func() *traversalNames {
		names := &traversalNames{path: extractPathAssignmentVariable(s.pattern)}
		structure := matchPatternStructure(ctx, s.pattern)
		for _, variable := range append(extractNodeVariables(structure), extractRelationshipVariables(structure)...) {
			names.variables = appendUniquePipelineBinding(names.variables, variable)
		}
		if names.path != "" {
			names.variables = appendUniquePipelineBinding(names.variables, names.path)
		}
		return names
	})
}

// traversalStructure is the pattern's relationships and nodes without the
// values of their properties. The operators only read it.
func (s *matchClauseShape) traversalStructure(ctx context.Context, e *StorageExecutor) *TraversalMatch {
	return s.traversal.get(ctx, func() *TraversalMatch {
		return e.parseTraversalPatternStructure(ctx, s.pattern)
	})
}

// matchClauseShapeFor returns the statement's shape of clause.
func matchClauseShapeFor(ctx context.Context, clause string) *matchClauseShape {
	return clauseAnalysisFor(ctx, clauseAnalysisMatchParts, clause, func(text string) *matchClauseShape {
		return readMatchClauseShape(ctx, text)
	})
}

func readMatchClauseShape(ctx context.Context, clause string) *matchClauseShape {
	shape := &matchClauseShape{clause: clause, body: pipelineClauseBody(clause, "MATCH")}
	if stripped, repeatable := stripRepeatableElements(ctx, shape.body); repeatable {
		shape.repeatable, shape.body, shape.clause = true, stripped, "MATCH "+stripped
	}
	shape.variables = boundPatternNodeVariables(ctx, shape.body)
	shape.pattern = shape.body
	if where := topLevelKeywordIndex(ctx, shape.body, "WHERE"); where >= 0 {
		shape.pattern = strings.TrimSpace(shape.body[:where])
		shape.where = strings.TrimSpace(shape.body[where+len("WHERE"):])
		shape.condition = normalizePipelineWhitespace(shape.where)
	}
	shape.shortest = indexASCIIFold(shape.body, "shortestpath") >= 0
	shape.quantified = hasQuantifiedGroup(shape.body)
	shape.edgeEndpoints = len(edgeEndpointVariables(shape.body)) > 0
	shape.product = len(splitTopLevelComma(shape.body)) > 1
	shape.parts = splitTopLevelComma(shape.pattern)
	last := len(shape.parts) - 1
	if last > 0 && extractPathAssignmentVariable(shape.parts[last]) != "" {
		shape.prefixedPath = true
		for _, part := range shape.parts[:last] {
			if !strings.HasPrefix(strings.TrimSpace(part), "(") || containsRelationshipPattern(part) {
				shape.prefixedPath = false
				break
			}
		}
	}
	shape.relationship = containsRelationshipPattern(shape.pattern)
	shape.anonymousNode = last == 0 && strings.HasPrefix(strings.TrimSpace(shape.parts[0]), "(") &&
		!containsRelationshipPattern(shape.parts[0]) && nodePatternStructure(shape.parts[0]).variable == ""
	if open, close := readRelationshipBracket(shape.pattern, 0, requireClosedRelationship); open >= 0 && close >= 0 {
		// Admission needs the variable and length, not a type list or normalized
		// traversal. The execution reader checks the complete accepted pattern.
		if declaration := relationshipDeclarationHead(shape.pattern[open+1 : close]); declaration.hasLength {
			shape.relationshipList = declaration.variable
		}
	}
	if (*StorageExecutor)(nil).isSingleNodePattern(shape.pattern) {
		shape.singleNode = true
		shape.nodePattern = shape.pattern
		if shape.pathVariable = extractPathAssignmentVariable(shape.pattern); shape.pathVariable != "" {
			// p = (n:L): the node pattern is what follows the assignment. Parsed
			// with the assignment, its variable was "p = (n" and it matched no
			// node.
			_, shape.nodePattern, _ = splitPathAssignment(shape.pattern)
		}
		shape.node = nodePatternStructure(shape.nodePattern)
	}
	return shape
}
