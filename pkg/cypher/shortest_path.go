// Shortest path Cypher syntax support for NornicDB.
// Implements shortestPath() and allShortestPaths() functions.
//
// Syntax:
//   MATCH p = shortestPath((start)-[*]-(end)) RETURN p
//   MATCH p = allShortestPaths((start)-[*]-(end)) RETURN p

package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// bfsCancelCheckMask is the bitmask used to check ctx.Done() periodically
// inside hot BFS loops. Checking on every iteration is measurable overhead
// for traversals over large fan-out graphs; checking once every 256 dequeues
// is enough to react to client disconnects/server shutdown within a few ms
// while keeping the per-iteration cost negligible. Power of two so the
// compiler turns the modulo into a single AND.
const bfsCancelCheckMask = 0xFF

func extractShortestPathCall(cypher string) (string, string, int, bool) {
	upperCypher := upperASCII(cypher)
	// Upper-case literals avoid upperASCII(funcName) allocations on every
	// statement; the compiler places this constant slice in static data.
	for _, upperFunc := range []string{"ALLSHORTESTPATHS", "SHORTESTPATH"} {
		searchStart := 0
		for searchStart < len(cypher) {
			idx := strings.Index(upperCypher[searchStart:], upperFunc)
			if idx < 0 {
				break
			}
			idx += searchStart
			if !functionNameStartsAt(cypher, idx) {
				searchStart = idx + 1
				continue
			}
			openParen := idx + len(upperFunc)
			for openParen < len(cypher) && (cyphertext.IsWhitespaceAt(cypher, openParen)) {
				openParen++
			}
			if openParen >= len(cypher) || cypher[openParen] != '(' {
				searchStart = idx + 1
				continue
			}
			closeParen := findMatchingParen(cypher, openParen)
			if closeParen < 0 {
				if upperFunc == "ALLSHORTESTPATHS" {
					return "allShortestPaths", "", idx, false
				}
				return "shortestPath", "", idx, false
			}
			if upperFunc == "ALLSHORTESTPATHS" {
				return "allShortestPaths", strings.TrimSpace(cypher[openParen+1 : closeParen]), idx, true
			}
			return "shortestPath", strings.TrimSpace(cypher[openParen+1 : closeParen]), idx, true
		}
	}
	return "", "", -1, false
}

// evaluateShortestPathValue evaluates shortestPath(...) / allShortestPaths(...)
// in expression position for one row. As in Neo4j, both endpoints must be
// variables bound by the row (the statement rewrite rejects an anonymous one,
// shortestPathExpressionError), and the labels and properties written on a
// bound endpoint filter it. The search is the MATCH clause's
// (shortestPathsBetween, #863). The value evaluator and the row evaluator
// (WHERE) both call it. handled=false lets the ordinary evaluator report its
// own error when the argument is not a traversal pattern.
func (e *StorageExecutor) evaluateShortestPathValue(ctx context.Context, funcName, pattern string, values pipelineRow) (interface{}, bool, error) {
	pattern, _ = canonicalizeStatementText(ctx, strings.TrimSpace(pattern))
	// The traversal reader consumes parenthesised slots. Keep the original
	// brackets for planning and type checks, including after binding maps.
	traversalText := func(text string) string {
		if strings.HasPrefix(text, "(") && strings.HasSuffix(text, ")") {
			return text
		}
		start, end, ok := shortestPathEndpointPatterns(text)
		if !ok {
			return text
		}
		return "(" + start[1:len(start)-1] + ")" + text[len(start):len(text)-len(end)] + "(" + end[1:len(end)-1] + ")"
	}
	match := e.parseTraversalPatternStructure(ctx, traversalText(pattern))
	if match == nil {
		return nil, false, nil
	}
	if err := shortestPathPatternError(funcName, pattern, match); err != nil {
		return nil, true, err
	}
	rowCtx, prepared, err := e.bindPatternProperties(ctx, pattern, values)
	if err != nil {
		return nil, true, err
	}
	ctx, pattern = rowCtx, prepared
	match = e.parseTraversalPattern(ctx, traversalText(pattern))
	if failure := getExpressionFailure(ctx); failure != nil {
		return nil, true, failure
	}
	if match == nil {
		return nil, false, nil
	}
	startPattern, endPattern, ok := shortestPathEndpointPatterns(pattern)
	if !ok {
		return nil, false, nil
	}
	pathVariable := generatedVariablePrefix + "sp_path"
	startVariable, endVariable := match.StartNode.variable, match.EndNode.variable
	plan, ok := shortestPathPlanContext(ctx, pattern, startPattern, endPattern, startVariable, endVariable, pathVariable, "")
	if !ok {
		if ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		return nil, true, errSelectedPathPattern(pattern)
	}
	findAll := strings.EqualFold(funcName, "allShortestPaths")
	start, _, err := plan.start.endpoint().bound(values)
	if err != nil {
		return nil, true, err
	}
	end, _, err := plan.end.endpoint().bound(values)
	if err != nil {
		return nil, true, err
	}
	if start == nil || end == nil || !e.matchesEndPattern(start, &match.StartNode) || !e.matchesEndPattern(end, &match.EndNode) {
		return nil, true, nil
	}
	row := pipelineRow{startVariable: values[startVariable], endVariable: values[endVariable]}
	rows, err := e.shortestPathsBetween(ctx, &shortestPathMatch{findAll: findAll, traversal: match, plan: plan}, start, end, row)
	if err != nil {
		return nil, true, err
	}
	if findAll {
		values := make([]interface{}, 0, len(rows))
		for _, bound := range rows {
			values = append(values, bound[pathVariable])
		}
		return values, true, nil
	}
	if len(rows) == 0 {
		return nil, true, nil
	}
	return rows[0][pathVariable], true, nil
}

func nodeToValue(n *storage.Node) interface{} {
	props := make(map[string]interface{}, len(n.Properties))
	for k, v := range n.Properties {
		props[k] = v
	}
	return map[string]interface{}{
		"elementId":  string(n.ID),
		"labels":     labelStringSlice(n.Labels),
		"properties": props,
	}
}

func labelStringSlice(in []string) []interface{} {
	out := make([]interface{}, len(in))
	for i, s := range in {
		out[i] = s
	}
	return out
}

// pathToMapContext converts a PathResult to a map representation while retaining cancellation.
func (e *StorageExecutor) pathToMapContext(ctx context.Context, path PathResult) map[string]interface{} {
	return e.pathToMapWithViews(ctx, path, nil)
}

func (e *StorageExecutor) pathToMapWithViews(ctx context.Context, path PathResult, views *deletedEntityViews) map[string]interface{} {
	if ctx.Err() != nil {
		return nil
	}
	nodes := make([]interface{}, len(path.Nodes))
	for i, n := range path.Nodes {
		if i&bfsCancelCheckMask == 0 && ctx.Err() != nil {
			return nil
		}
		nodes[i] = n
		if n != nil {
			if id, typed := storage.ParseEdgeEndpointID(n.ID); typed {
				if views != nil {
					identity := &storage.Edge{Database: n.RuntimeMetadata().Database, ID: id}
					if views.deleted.contains(identity) {
						nodes[i] = views.edge(identity)
						continue
					}
				}
				edge, err := e.getStorage(ctx).GetEdge(ctx, id)
				if err != nil {
					recordExpressionFailure(ctx, err)
					return nil
				}
				nodes[i] = edge
			}
		}
	}

	rels := make([]interface{}, len(path.Relationships))
	for i, r := range path.Relationships {
		if i&bfsCancelCheckMask == 0 && ctx.Err() != nil {
			return nil
		}
		rels[i] = e.edgeToMap(r)
	}

	return map[string]interface{}{
		"_pathResult":   path,
		"nodes":         nodes,
		"relationships": rels,
		"length":        int64(path.Length),
	}
}

// pathValueParts returns the nodes and relationships of a path value. Path
// values come in two map shapes - pathToMap's ("relationships" holds
// relationship maps) and the path-context evaluator's ("rels" holds
// relationships) - and both carry the PathResult under "_pathResult", which
// is authoritative: nodes are *storage.Node and relationships *storage.Edge
// whichever shape the value has. The "nodes" / "rels" keys are read only when
// "_pathResult" is absent. hasNodes / hasRelationships report whether the
// value carried them.
func pathValueParts(path map[string]interface{}) (nodes, relationships []interface{}, hasNodes, hasRelationships bool) {
	var result *PathResult
	switch typed := path["_pathResult"].(type) {
	case PathResult:
		result = &typed
	case *PathResult:
		result = typed
	}
	if result != nil {
		nodes = make([]interface{}, len(result.Nodes))
		for index, node := range result.Nodes {
			nodes[index] = node
			if node != nil {
				if _, typed := storage.ParseEdgeEndpointID(node.ID); typed {
					if resolved, ok := path["nodes"].([]interface{}); ok && index < len(resolved) {
						nodes[index] = resolved[index]
					}
				}
			}
		}
		relationships = make([]interface{}, len(result.Relationships))
		for index, relationship := range result.Relationships {
			relationships[index] = relationship
		}
		return nodes, relationships, true, true
	}
	if raw, found := path["nodes"]; found {
		nodes, hasNodes = toAnySlice(raw), true
	}
	if raw, found := path["rels"]; found {
		relationships, hasRelationships = toAnySlice(raw), true
	}
	return nodes, relationships, hasNodes, hasRelationships
}

// LinkPathFields returns the portable fields for a path such as
// p=[a]-[:C]->[b]. Bolt and HTTP native paths require nodes in every
// endpoint slot. Use the caller-visible values already resolved by
// pathToMapWithViews, never the storage descriptors in p.Nodes.
func (p *PathResult) LinkPathFields(row map[string]any) (map[string]any, bool) {
	if p != nil {
		for _, n := range p.Nodes {
			if isRelationshipDescriptor(n) {
				return map[string]any{"endpoints": row["nodes"], "relationships": row["relationships"], "length": row["length"]}, true
			}
		}
	}
	return nil, false
}
