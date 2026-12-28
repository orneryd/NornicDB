package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

type mergeRelationshipDirection uint8

const (
	mergeRelationshipOutgoing mergeRelationshipDirection = iota
	mergeRelationshipIncoming
	mergeRelationshipUndirected
)

type mergeRelationshipPattern struct {
	pathVariable       string
	startVariable      string
	endVariable        string
	startNode, endNode *storage.Node
	startNodePattern   nodePatternInfo
	endNodePattern     nodePatternInfo
	relVariable        string
	relType            string
	properties         map[string]interface{}
	direction          mergeRelationshipDirection
	// endContent and relProps are the end node's and the relationship's
	// text: a map that reads the pattern's own variables is read again once
	// they are bound (executeMergeWithContext).
	endContent string
	relProps   string
}

// mergeRelationshipShape is a relationship MERGE pattern's text split into
// its parts; its property maps are still text.
type mergeRelationshipShape struct {
	pathVariable string
	direction    mergeRelationshipDirection
	startContent string
	endContent   string
	relVariable  string
	relType      string
	relProps     string
}

func undirectedEndpoint(after string) bool {
	rest, ok := strings.CutPrefix(after, "-")
	if !ok {
		return false
	}
	rest = strings.TrimSpace(rest)
	return strings.HasPrefix(rest, "(") || strings.HasPrefix(rest, "[")
}

// parseMergeRelationshipShape converts every supported relationship
// direction into one shape. It deliberately reuses the CREATE relationship
// parser so delimiter, quoted-string, and nested-list handling cannot
// diverge.
func (e *StorageExecutor) parseMergeRelationshipShape(pattern string) (*mergeRelationshipShape, error) {
	shape := &mergeRelationshipShape{}
	pattern = strings.TrimSpace(pattern)
	if shape.pathVariable = extractPathAssignmentVariable(pattern); shape.pathVariable != "" {
		pattern = strings.TrimSpace(pattern[strings.Index(pattern, "=")+1:])
	}

	openBracket, closeBracket := readRelationshipBracket(pattern, 0, requireClosedRelationship)
	if openBracket < 0 || closeBracket < 0 {
		return nil, localizedError(localization.CypherMutationsRelationshipPatternUnmatchedBracket(), nil)
	}

	normalized := pattern
	afterRelationship := strings.TrimSpace(pattern[closeBracket+1:])
	incoming := strings.HasSuffix(strings.TrimSpace(pattern[:openBracket]), "<-")
	if !incoming && undirectedEndpoint(afterRelationship) {
		shape.direction = mergeRelationshipUndirected
		normalized = pattern[:closeBracket+1] + "->" + strings.TrimSpace(afterRelationship[1:])
	}

	startContent, relationshipContent, endContent, reverse, remainder, err := e.parseCreateRelPatternWithVars(normalized)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(remainder) != "" {
		return nil, localizedError(localization.CypherMutationsRelationshipPropertiesInvalid(), nil)
	}
	if shape.direction != mergeRelationshipUndirected {
		if reverse {
			shape.direction = mergeRelationshipIncoming
		} else {
			shape.direction = mergeRelationshipOutgoing
		}
	}
	shape.startContent, shape.endContent = startContent, endContent
	shape.relVariable, shape.relType, shape.relProps, err = parseCreateRelationshipContent(relationshipContent)
	if err != nil {
		return nil, err
	}
	return shape, nil
}

// parseMergeRelationshipPattern parses a relationship MERGE pattern's text
// with its property maps read against the bound nodes and relationships
// (parseMergeProperties).
func (e *StorageExecutor) parseMergeRelationshipPattern(ctx context.Context, pattern string, nodeContext map[string]*storage.Node, relContext map[string]*storage.Edge) (*mergeRelationshipPattern, error) {
	shape, err := e.parseMergeRelationshipShape(pattern)
	if err != nil {
		return nil, err
	}
	start, startNode, err := e.parseMergeEndpointPattern(ctx, shape.startContent, nodeContext, relContext)
	if err != nil {
		return nil, err
	}
	end, endNode, err := e.parseMergeEndpointPattern(ctx, shape.endContent, nodeContext, relContext)
	if err != nil {
		return nil, err
	}
	props, err := e.parseMergeProperties(ctx, shape.relProps, nodeContext, relContext)
	if err != nil {
		return nil, err
	}
	return &mergeRelationshipPattern{
		pathVariable: shape.pathVariable, direction: shape.direction,
		startNode: startNode, endNode: endNode,
		startNodePattern: start, endNodePattern: end, startVariable: start.variable, endVariable: end.variable,
		relVariable: shape.relVariable, relType: shape.relType, properties: props,
		endContent: shape.endContent, relProps: shape.relProps,
	}, nil
}

// mergeEndpointBinding checks scope before evaluating any property maps. A
// missing node can be created by a whole-path MERGE. A bracketed endpoint
// must already name a relationship.
func mergeEndpointBinding(content string, row pipelineRow) (bool, error) {
	name, relationship := edgeEndpointName(content)
	if !relationship {
		name = nodePatternStructure(content).variable
	}
	if missingRelationshipEndpoint(row, name) {
		return false, relationshipEndpointMissingError(name)
	}
	if relationship {
		if edge, _ := row[name].(*storage.Edge); edge == nil {
			return false, edgeEndpointTypeError(name)
		}
		return true, nil
	}
	node, _ := row[name].(*storage.Node)
	return node != nil, nil
}

// Keep descriptors local to the identity and path machinery. Expressions,
// actions and result rows must keep seeing the original relationship.
func (e *StorageExecutor) parseMergeEndpointPattern(ctx context.Context, content string, nodeContext map[string]*storage.Node, relContext map[string]*storage.Edge) (nodePatternInfo, *storage.Node, error) {
	if name, ok := edgeEndpointName(content); ok {
		edge := relContext[name]
		if edge == nil {
			return nodePatternInfo{}, nil, edgeEndpointTypeError(name)
		}
		return nodePatternInfo{variable: name}, relationshipDescriptor(edge), nil
	}
	head, props := splitNodePatternProperties("(" + content + ")")
	info := nodePatternInfo{}
	info.variable, info.labels, info.labelErr = parseNodeHead(head)
	if err := validateUserNodeLabels(info.labels); err != nil {
		return info, nil, err
	}
	var err error
	info.properties, err = e.parseMergeProperties(ctx, props, nodeContext, relContext)
	return info, nodeContext[info.variable], err
}

func findParsedMergeRelationships(ctx context.Context,
	store storage.Engine,
	cache *relationshipMergeIdentityCache,
	pattern *mergeRelationshipPattern,
	startNode *storage.Node,
	endNode *storage.Node,
) ([]*storage.Edge, error) {
	lookupStart, lookupEnd := startNode, endNode
	if pattern.direction == mergeRelationshipIncoming {
		lookupStart, lookupEnd = endNode, startNode
	}
	matches, err := cache.relationships(ctx, store, lookupStart.ID, lookupEnd.ID, pattern.relType, pattern.properties)
	if err != nil || pattern.direction != mergeRelationshipUndirected {
		return matches, err
	}
	reverse, err := cache.relationships(ctx, store, lookupEnd.ID, lookupStart.ID, pattern.relType, pattern.properties)
	if err != nil {
		return nil, err
	}
	seen := make(map[storage.EdgeID]struct{}, len(matches)+len(reverse))
	combined := make([]*storage.Edge, 0, len(matches)+len(reverse))
	for _, edge := range append(matches, reverse...) {
		if _, exists := seen[edge.ID]; exists {
			continue
		}
		seen[edge.ID] = struct{}{}
		combined = append(combined, edge)
	}
	return combined, nil
}
