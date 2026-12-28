package cypher

import (
	"context"
	"errors"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// The DFS and mutation planners address both kinds of endpoint by a scoped
// identity. This descriptor is transient. Row bindings use the original edge.
func relationshipDescriptor(rel *storage.Edge) *storage.Node {
	n := &storage.Node{ID: storage.EdgeEndpointID(rel.ID)}
	if rel.Database != "" {
		n.SetRuntimeMetadata(storage.NodeRuntimeMetadata{Database: rel.Database})
	}
	return n
}

type patternEndpoint struct {
	nodePatternInfo
	relationship bool
}

func (e *StorageExecutor) parseEndpoint(ctx context.Context, text string) (patternEndpoint, error) {
	text = strings.TrimSpace(text)
	if name, ok := edgeEndpointName(text); ok {
		return patternEndpoint{nodePatternInfo: nodePatternInfo{variable: name}, relationship: true}, nil
	}
	if !strings.HasPrefix(text, "(") {
		return patternEndpoint{}, sharedClauseSyntaxError("Expected a node or [relationship] endpoint")
	}
	info, err := e.parseNodePattern(ctx, text)
	return patternEndpoint{nodePatternInfo: info}, err
}

func (p patternEndpoint) bound(row pipelineRow) (*storage.Node, bool, error) {
	v, ok := row[p.variable]
	if !ok || p.variable == "" {
		return nil, false, nil
	}
	if v == nil {
		return nil, true, nil
	}
	if p.relationship {
		rel, ok := v.(*storage.Edge)
		if !ok || rel == nil {
			return nil, true, edgeEndpointTypeError(p.variable)
		}
		return relationshipDescriptor(rel), true, nil
	}
	node, _ := v.(*storage.Node)
	return node, true, boundPatternNodeValueError(p.variable, v)
}

func (e *StorageExecutor) endpointSeeds(ctx context.Context, start patternEndpoint, rel *RelationshipPattern, row pipelineRow) ([]*storage.Node, error) {
	var seeds []*storage.Node
	err := e.visitEndpointSeeds(ctx, start, rel, row, func(node *storage.Node, _ *storage.Edge) error {
		seeds = append(seeds, node)
		return nil
	})
	return seeds, err
}

// visitEndpointSeeds lets the traversal stop a population scan when the
// downstream window is full. Pass the already loaded source relationship
// alongside its descriptor so the walk need not read it again.
func (e *StorageExecutor) visitEndpointSeeds(ctx context.Context, start patternEndpoint, rel *RelationshipPattern, row pipelineRow, visit func(*storage.Node, *storage.Edge) error) error {
	if bound, ok, err := start.bound(row); ok {
		if bound == nil || err != nil {
			return err
		}
		return visit(bound, nil)
	}
	if !start.relationship {
		nodes, _, err := e.collectPipelineInitialNodeCandidates(ctx, start.nodePatternInfo, "", pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1})
		if err != nil {
			return err
		}
		return visitNodeList(nodes, func(n *storage.Node) error { return visit(n, nil) })
	}
	store := e.getStorage(ctx)
	if rel.MinHops == 0 {
		return storage.StreamEdgesByType(ctx, store, "", func(r *storage.Edge) error { return visit(relationshipDescriptor(r), nil) })
	}
	// Seed from link adjacency, once per distinct source. A bound source
	// above uses the ordinary adjacency index without a population scan.
	seen := make(map[storage.EdgeID]bool)
	// Select the first eligible hop, even for a variable-length pattern.
	// Later hops are searched by the traversal, never by this seed scan.
	m := &TraversalMatch{Relationship: RelationshipPattern{Direction: rel.Direction, Types: rel.Types, MinHops: 1, MaxHops: 1}}
	return planTraversalScan(m).visitEdges(ctx, e, m, func(_ *storage.Edge, source, _ storage.NodeID) error {
		id, ok := storage.ParseEdgeEndpointID(source)
		if !ok || seen[id] {
			return nil
		}
		seen[id] = true
		r, err := store.GetEdge(ctx, id)
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return visit(relationshipDescriptor(r), r)
	})
}

func bindEndpointValue(row pipelineRow, variable string, value any) bool {
	if variable == "" {
		return true
	}
	if bound, ok := row[variable]; ok {
		return pipelineBindingValuesEqual(bound, value)
	}
	row[variable] = value
	return true
}

type endpointWalk struct {
	row  pipelineRow
	path PathResult
}

func (walk endpointWalk) extend(next pipelineRow, path PathResult) endpointWalk {
	if len(walk.path.Nodes) == 0 {
		return endpointWalk{next, path}
	}
	prefix := walk.path
	prefix.Nodes = append(prefix.Nodes[:len(prefix.Nodes):len(prefix.Nodes)], path.Nodes[1:]...)
	prefix.Relationships = append(prefix.Relationships[:len(prefix.Relationships):len(prefix.Relationships)], path.Relationships...)
	prefix.Length += path.Length
	return endpointWalk{next, prefix}
}

// endpointSegment uses the same DFS as node traversal. The only additional
// work is loading a typed endpoint as a relationship and binding its value.
func (e *StorageExecutor) endpointSegment(ctx context.Context, walk endpointWalk, segment, where string, limit int) ([]endpointWalk, error) {
	row := walk.row
	ctx, segment, err := e.bindPatternProperties(ctx, segment, row)
	if err != nil {
		return nil, err
	}
	l, r := -1, -1
	forEachRelationshipSource(segment, func(start, _, _, end int, _, _ bool) bool { l, r = start, end; return false })
	if l < 0 {
		return nil, sharedClauseSyntaxError("Expected a relationship between endpoints")
	}
	from, err := e.parseEndpoint(ctx, segment[:l])
	if err != nil {
		return nil, err
	}
	to, err := e.parseEndpoint(ctx, segment[r:])
	if err != nil {
		return nil, err
	}
	rel, err := e.parseRelationshipPattern(ctx, segment[l:r])
	if err != nil {
		return nil, err
	}
	target, bound, err := to.bound(row)
	if err != nil || bound && target == nil {
		return nil, err
	}
	// A previously matched endpoint supplies the starting identity even if
	// written on the right. Restore path order before extending the prefix.
	_, sourceBound := row[from.variable]
	sourceBound = len(walk.path.Nodes) > 0 || (sourceBound && from.variable != "")
	reverse := bound && !sourceBound
	if reverse {
		from, to = to, from
		rel.Direction = reverseDirection(rel.Direction)
		sourceBound, bound = true, false
	}
	match := &TraversalMatch{StartNode: from.nodePatternInfo, Relationship: *rel, startRelationship: from.relationship}
	var seeds []*storage.Node
	candidates, indexed, err := e.relationshipPropertySeeds(ctx, match, where)
	if err != nil || indexed && len(candidates) == 0 {
		return nil, err
	}
	if indexed {
		seeds, err = e.pinRelationshipSeeds(ctx, candidates, match, !sourceBound, false)
		if err != nil {
			return nil, err
		}
	}
	var out []endpointWalk
	expand := func(start *storage.Node, edge *storage.Edge) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !from.relationship && !e.pipelineNodeMatchesPattern(ctx, start, from.nodePatternInfo) {
			return nil
		}
		state := e.newTraversalContext(ctx, start, rel)
		state.pinnedRelationship, state.pinnedByStart = match.pinnedRelationship, match.pinnedByStart
		for _, used := range walk.path.Relationships {
			state.usedEdges[used.Identity()] = true
		}
		state.edgeEndpoints = make(map[storage.NodeID]*storage.Edge)
		if bound {
			state.endNodeID = storage.NodeID(target.IdentityKey())
		}
		var source any = start
		if from.relationship {
			if edge == nil {
				id, _ := storage.ParseEdgeEndpointID(start.ID)
				var err error
				edge, err = e.getStorage(ctx).GetEdge(ctx, id)
				if errors.Is(err, storage.ErrNotFound) {
					return nil
				}
				if err != nil {
					return err
				}
			}
			state.edgeEndpoints[start.ID] = edge
			source = edge
		}
		state.pathYield = func(path PathResult) bool {
			end := path.Nodes[len(path.Nodes)-1]
			var dest any = end
			endpoint := state.edgeEndpoints[end.ID]
			if to.relationship != (endpoint != nil) {
				return true
			}
			if to.relationship {
				dest = endpoint
			} else if !e.pipelineNodeMatchesPattern(ctx, end, to.nodePatternInfo) {
				return true
			}
			next := copyPipelineRow(row)
			if !bindEndpointValue(next, from.variable, source) || !bindEndpointValue(next, to.variable, dest) {
				return true
			}
			if reverse {
				path = reversePathResult(path)
			}
			var link any = path.Relationships
			if !rel.VariableLength {
				link = path.Relationships[0]
			}
			if bindEndpointValue(next, rel.Variable, link) {
				out = append(out, walk.extend(next, path))
				return limit <= 0 || len(out) < limit
			}
			return true
		}
		// A LIMIT is a budget on accepted rows, not raw relationships.
		// When just one row remains, try the first neighbor. If the
		// endpoint is missing, hidden or fails the pattern, read all
		// candidates before concluding the match is empty.
		state.probeFirst = !indexed && !bound && rel.MinHops == 1 && rel.MaxHops == 1 && limit-len(out) == 1
		e.findPaths(state, start, []*storage.Node{start}, nil, 0, nil, nil)
		if state.probeFirst && len(out) < limit && getExpressionFailure(ctx) == nil {
			state.probeFirst = false
			e.findPaths(state, start, []*storage.Node{start}, nil, 0, nil, nil)
		}
		if err := getExpressionFailure(ctx); err != nil {
			return err
		}
		if limit > 0 && len(out) >= limit {
			return storage.ErrIterationStopped
		}
		return nil
	}
	if n := len(walk.path.Nodes); n > 0 {
		err = expand(walk.path.Nodes[n-1], nil)
	} else if indexed && !sourceBound {
		err = visitNodeList(seeds, func(n *storage.Node) error { return expand(n, nil) })
	} else {
		err = e.visitEndpointSeeds(ctx, from, rel, row, expand)
	}
	if err != nil && !errors.Is(err, storage.ErrIterationStopped) {
		return nil, err
	}
	return out, nil
}

func (e *StorageExecutor) endpointMatch(ctx context.Context, rows []pipelineRow, body string, optional bool, earlyLimit int) ([]pipelineRow, error) {
	body, _ = canonicalizeStatementText(ctx, body)
	where := ""
	if at := topLevelKeywordIndex(ctx, body, "WHERE"); at >= 0 {
		where, body = strings.TrimSpace(body[at+5:]), strings.TrimSpace(body[:at])
		earlyLimit = -1 // A WHERE can reject a complete path.
	}
	parts := splitTopLevelComma(body)
	if len(parts) == 0 {
		return nil, sharedClauseSyntaxError("Expected a MATCH pattern")
	}
	pathNames := make([]string, len(parts))
	for i, part := range parts {
		pathNames[i] = extractPathAssignmentVariable(part)
	}
	var out []pipelineRow
	for _, row := range rows {
		current := []pipelineRow{row}
		// A comma product owns relationship uniqueness across all of its
		// paths, including unnamed connectors and mixed endpoint kinds.
		// Endpoints themselves are bindings, not traversed relationships.
		if len(parts) > 1 || where != "" && len(edgeEndpointVariables(body)) == 0 {
			expanded, handled, err := e.pipelineApplyMatchProduct(ctx, current, matchClauseShapeFor(ctx, "MATCH "+body))
			if err != nil {
				return nil, err
			}
			if !handled {
				return nil, sharedClauseSyntaxError("Invalid MATCH pattern")
			}
			current = expanded
		} else if quantified, ok, err := parseQuantifiedPathMatch(ctx, body); ok || err != nil {
			if err != nil {
				return nil, err
			}
			current, err = e.pipelineApplyQuantifiedPathMatch(ctx, current, quantified)
			if err != nil {
				return nil, err
			}
		} else {
			segments := mergePathSegments(normalizeAnonymousTraversalRelationships(body))
			if len(segments) == 0 {
				return nil, sharedClauseSyntaxError("Expected a connected relationship pattern")
			}
			walks := []endpointWalk{{row: row}}
			for index, segment := range segments {
				var expanded []endpointWalk
				for _, input := range walks {
					// Only the final hop can satisfy the projected row budget.
					limit := -1
					if index == len(segments)-1 && earlyLimit > 0 {
						limit = earlyLimit - len(out) - len(expanded)
						if limit <= 0 {
							break
						}
					}
					matches, err := e.endpointSegment(ctx, input, segment, where, limit)
					if err != nil {
						return nil, err
					}
					expanded = append(expanded, matches...)
				}
				walks = expanded
			}
			name := pathNames[0]
			current = make([]pipelineRow, len(walks))
			for i, walk := range walks {
				if name != "" {
					walk.row[name] = e.pathToMapContext(ctx, walk.path)
				}
				current[i] = walk.row
			}
		}
		current = e.filterPipelineRows(ctx, current, where)
		if optional && len(current) == 0 {
			empty := copyPipelineRow(row)
			for _, name := range append(extractNodeVariables(body), extractRelationshipVariables(body)...) {
				if _, ok := empty[name]; !ok {
					empty[name] = nil
				}
			}
			for _, name := range pathNames {
				if _, bound := empty[name]; name != "" && !bound {
					empty[name] = nil
				}
			}
			current = []pipelineRow{empty}
		}
		out = append(out, current...)
		if earlyLimit > 0 && len(out) >= earlyLimit {
			break
		}
	}
	return out, nil
}

func pathEndpointDescriptor(value any) *storage.Node {
	if rel, ok := value.(*storage.Edge); ok && rel != nil {
		return relationshipDescriptor(rel)
	}
	node, _ := value.(*storage.Node)
	return node
}

func (e *StorageExecutor) selectedRelationship(ctx context.Context, node *storage.Node) *storage.Edge {
	id, ok := storage.ParseEdgeEndpointID(node.ID)
	if !ok {
		return nil
	}
	return e.readEndpointRelationship(ctx, id)
}

// Traversal and path binding both skip invisible or missing endpoints.
// A storage failure must still fail the statement.
func (e *StorageExecutor) readEndpointRelationship(ctx context.Context, id storage.EdgeID) *storage.Edge {
	rel, err := e.getStorage(ctx).GetEdge(ctx, id)
	if err != nil {
		if !errors.Is(err, storage.ErrNotFound) {
			recordExpressionFailure(ctx, err)
		}
		return nil
	}
	return rel
}

func isRelationshipDescriptor(node *storage.Node) bool {
	if node == nil {
		return false
	}
	_, rel := storage.ParseEdgeEndpointID(node.ID)
	return rel
}
