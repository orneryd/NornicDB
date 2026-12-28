package cypher

import (
	"context"
	"fmt"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// pipelineApplyMatchProduct matches the comma-separated parts of one MATCH,
// part by part, and keeps the combinations its WHERE accepts. A WHERE
// condition that reads one node part's variable only (id(a) = $x,
// a.name STARTS WITH 'x') is matched with that part, so its seeks and filters
// narrow the part before any combination is built, as Neo4j plans it below
// its CartesianProduct; only the other conditions are evaluated on the
// combinations (#940).
func (e *StorageExecutor) pipelineApplyMatchProduct(ctx context.Context, rows []pipelineRow, shape *matchClauseShape) ([]pipelineRow, bool, error) {
	if joined, handled, err := e.pipelineApplyNodeJoinProduct(ctx, rows, shape); handled || err != nil {
		return joined, handled, err
	}
	product := shape.matchProduct(ctx)
	where := product.rest
	var hidden, paths []string
	usedNames := strings.Join(shape.parts, " ") + " " + where
	newBinding := func() string {
		for index := 0; ; index++ {
			name := fmt.Sprintf("__nornic_match_product_%d", index)
			if referencesVariable(usedNames, name) {
				continue
			}
			bound := false
			for _, row := range rows {
				if _, exists := row[name]; exists {
					bound = true
					break
				}
			}
			if !bound {
				usedNames += " " + name
				hidden = append(hidden, name)
				return name
			}
		}
	}
	for _, read := range product.parts {
		if err := ctx.Err(); err != nil {
			return nil, true, err
		}
		part := read.text
		if read.relationship {
			path := read.path
			if path == "" {
				path = newBinding()
				part = path + " = " + part
			}
			paths = append(paths, path)
		} else if read.node {
			if read.variable == "" {
				part = "(" + newBinding() + part[1:]
			} else if own := product.nodeWhere[read.variable]; own != "" {
				part += " WHERE " + own
			}
		}
		expanded, handled, err := e.pipelineApplyMatch(ctx, rows, "MATCH "+part)
		if !handled || err != nil {
			return expanded, handled, err
		}
		rows = expanded
		if len(paths) > 1 {
			filtered := rows[:0]
			for _, row := range rows {
				if repeatableElements(ctx) || pipelineProductPathsUnique(row, paths) {
					filtered = append(filtered, row)
				}
			}
			rows = filtered
		}
	}
	filtered := rows[:0]
	for _, row := range rows {
		if strings.TrimSpace(where) != "" && !e.evaluateRowPredicate(ctx, where, row) {
			continue
		}
		for _, name := range hidden {
			delete(row, name)
		}
		filtered = append(filtered, row)
	}
	if failure := getExpressionFailure(ctx); failure != nil {
		return nil, true, failure
	}
	return filtered, true, nil
}

// matchProductShape is what the product reads from its MATCH: the parts, and the
// WHERE divided among the node parts.
type matchProductShape struct {
	parts     []matchProductPart
	nodeWhere map[string]string
	rest      string
}

type matchProductPart struct {
	text               string
	relationship, node bool
	path               string // of a relationship pattern
	variable           string // of a node
}

// matchProduct returns the clause's reading, which callers only read.
func (s *matchClauseShape) matchProduct(ctx context.Context) *matchProductShape {
	return s.several.get(ctx, func() *matchProductShape {
		product := &matchProductShape{parts: make([]matchProductPart, len(s.parts))}
		variables := make([]string, 0, len(s.parts))
		for index, text := range s.parts {
			part := matchProductPart{text: strings.TrimSpace(text)}
			if part.relationship = containsRelationshipPattern(part.text); part.relationship {
				part.path = extractPathAssignmentVariable(part.text)
			} else if part.node = strings.HasPrefix(part.text, "("); part.node {
				if part.variable = nodePatternStructure(part.text).variable; part.variable != "" {
					variables = append(variables, part.variable)
				}
			}
			product.parts[index] = part
		}
		product.nodeWhere, product.rest = splitWhereByVariable(ctx, s.where, variables)
		return product
	})
}

// nodeJoinShape is a MATCH of node parts whose WHERE joins two of them.
type nodeJoinShape struct {
	templates []*pipelineNodeMatchTemplate
	nodeWhere map[string]string
}

// readNodeJoinShape reads the parts and WHERE of a MATCH, nil when they are no such
// join.
func (e *StorageExecutor) readNodeJoinShape(ctx context.Context, parts []string, where string) *nodeJoinShape {
	templates := make([]*pipelineNodeMatchTemplate, len(parts))
	variables := make(map[string]struct{}, len(parts))
	for index, part := range parts {
		template := e.pipelineNodeMatchTemplateFor(ctx, "MATCH "+strings.TrimSpace(part))
		if ctx.Err() != nil || !template.usable || template.labelErr != nil {
			return nil
		}
		if _, repeated := variables[template.variable]; repeated {
			return nil
		}
		variables[template.variable] = struct{}{}
		templates[index] = template
	}
	for _, template := range templates {
		for _, property := range template.properties {
			if !forEachSemanticExpressionReference(property.expr, func(variable, _ string, _ bool, _ int) bool {
				_, dependent := variables[variable]
				return !dependent
			}) {
				return nil
			}
		}
	}
	joinable := false
	for _, term := range splitTopLevelAndConjuncts(ctx, where) {
		left, _, right, _, _, equality := parseCartesianVarPropEqualityTerm(strings.TrimSpace(term))
		_, leftLocal := variables[left]
		_, rightLocal := variables[right]
		joinable = joinable || equality && leftLocal && rightLocal && left != right
	}
	if !joinable {
		return nil
	}
	names := make([]string, 0, len(variables))
	for name := range variables {
		names = append(names, name)
	}
	nodeWhere, _ := splitWhereByVariable(ctx, where, names)
	return &nodeJoinShape{templates: templates, nodeWhere: nodeWhere}
}

// pipelineApplyNodeJoinProduct joins node parts on a WHERE property
// equality (a.k = b.k) instead of building every combination. Each part's
// candidates are narrowed by the conditions that read its variable only
// (splitWhereByVariable) first.
func (e *StorageExecutor) pipelineApplyNodeJoinProduct(ctx context.Context, rows []pipelineRow, shape *matchClauseShape) ([]pipelineRow, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	if strings.TrimSpace(shape.where) == "" {
		return nil, false, nil
	}
	join := shape.join.get(ctx, func() *nodeJoinShape { return e.readNodeJoinShape(ctx, shape.parts, shape.where) })
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	if join == nil {
		return nil, false, nil
	}
	templates, nodeWhere, where := join.templates, join.nodeWhere, shape.where
	var out []pipelineRow
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, true, err
		}
		matches := make([]struct {
			variable string
			nodes    []*storage.Node
		}, len(templates))
		for index, template := range templates {
			pattern, resolved, evalErr := template.node(ctx, e, row)
			if evalErr != nil {
				return nil, true, evalErr
			}
			if !resolved {
				return nil, true, newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "Cannot evaluate MATCH properties")
			}
			var nodes []*storage.Node
			if value, bound := row[pattern.variable]; bound {
				if node, typed := value.(*storage.Node); typed && node != nil && e.pipelineNodeMatchesPattern(ctx, node, pattern) {
					nodes = []*storage.Node{node}
				}
			} else {
				own := nodeWhere[pattern.variable]
				rowCtx := withValueBindings(ctx, row)
				var whereApplied bool
				var err error
				nodes, whereApplied, err = e.collectPipelineInitialNodeCandidates(rowCtx, pattern, own, pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1})
				if err != nil {
					return nil, true, err
				}
				if own != "" && !whereApplied {
					nodes = e.filterNodes(rowCtx, nodes, pattern.variable, own)
				}
			}
			matches[index].variable, matches[index].nodes = pattern.variable, nodes
		}
		combinations, _ := e.buildCombinationsUsingWhereJoin(ctx, matches, where)
		for _, combination := range combinations {
			joined := make(pipelineRow, len(row)+len(combination))
			for name, value := range row {
				joined[name] = value
			}
			for name, node := range combination {
				joined[name] = node
			}
			if e.evaluateRowPredicate(ctx, where, joined) {
				out = append(out, joined)
			}
		}
	}
	if failure := getExpressionFailure(ctx); failure != nil {
		return nil, true, failure
	}
	return out, true, nil
}

func pipelineProductPathsUnique(row pipelineRow, variables []string) bool {
	seen := make(map[storage.EntityIdentity]struct{})
	for _, variable := range variables {
		value, ok := row[variable].(map[string]interface{})
		if !ok {
			return false
		}
		_, relationships, _, ok := pathValueParts(value)
		if !ok {
			return false
		}
		for _, relationship := range relationships {
			edge, ok := relationship.(*storage.Edge)
			if !ok || edge == nil {
				return false
			}
			if _, reused := seen[edge.Identity()]; reused {
				return false
			}
			seen[edge.Identity()] = struct{}{}
		}
	}
	return true
}
