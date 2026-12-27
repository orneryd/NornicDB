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
	if bound, ok, err := start.bound(row); ok {
		if bound == nil || err != nil {
			return nil, err
		}
		return []*storage.Node{bound}, nil
	}
	if !start.relationship {
		nodes, _, err := e.collectPipelineInitialNodeCandidates(ctx, start.nodePatternInfo, "", pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1})
		return nodes, err
	}
	var seeds []*storage.Node
	store := e.getStorage(ctx)
	if rel.MinHops == 0 {
		err := storage.StreamEdgesByType(ctx, store, "", func(r *storage.Edge) error { seeds = append(seeds, relationshipDescriptor(r)); return nil })
		return seeds, err
	}
	// Seed from link adjacency, once per distinct source. A bound source
	// above uses the ordinary adjacency index without a population scan.
	seen := make(map[storage.EdgeID]bool)
	// Select the first eligible hop, even for a variable-length pattern.
	// Later hops are searched by the traversal, never by this seed scan.
	m := &TraversalMatch{Relationship: RelationshipPattern{Direction: rel.Direction, Types: rel.Types, MinHops: 1, MaxHops: 1}}
	err := planTraversalScan(m).visitEdges(ctx, e, m, func(_ *storage.Edge, source, _ storage.NodeID) error {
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
		seeds = append(seeds, relationshipDescriptor(r))
		return nil
	})
	return seeds, err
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
func (e *StorageExecutor) endpointSegment(ctx context.Context, walk endpointWalk, segment string) ([]endpointWalk, error) {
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
	var starts []*storage.Node
	if n := len(walk.path.Nodes); n > 0 {
		starts = walk.path.Nodes[n-1:]
	} else {
		starts, err = e.endpointSeeds(ctx, from, rel, row)
	}
	if err != nil {
		return nil, err
	}
	var out []endpointWalk
	for _, start := range starts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !from.relationship && !e.pipelineNodeMatchesPattern(ctx, start, from.nodePatternInfo) {
			continue
		}
		state := e.newTraversalContext(ctx, start, rel)
		for _, used := range walk.path.Relationships {
			state.usedEdges[used.Identity()] = true
		}
		state.edgeEndpoints = make(map[storage.NodeID]*storage.Edge)
		if bound {
			state.endNodeID = storage.NodeID(target.IdentityKey())
		}
		var source any = start
		if from.relationship {
			id, _ := storage.ParseEdgeEndpointID(start.ID)
			edge, err := e.getStorage(ctx).GetEdge(ctx, id)
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			if err != nil {
				return nil, err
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
			var link any = path.Relationships
			if !rel.VariableLength {
				link = path.Relationships[0]
			}
			if bindEndpointValue(next, rel.Variable, link) {
				out = append(out, walk.extend(next, path))
			}
			return true
		}
		e.findPaths(state, start, []*storage.Node{start}, nil, 0, nil, nil)
		if err := getExpressionFailure(ctx); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (e *StorageExecutor) endpointMatch(ctx context.Context, rows []pipelineRow, body string, optional bool) ([]pipelineRow, error) {
	body, _ = canonicalizeStatementText(ctx, body)
	where := ""
	if at := topLevelKeywordIndex(ctx, body, "WHERE"); at >= 0 {
		where, body = strings.TrimSpace(body[at+5:]), strings.TrimSpace(body[:at])
	}
	parts := splitTopLevelComma(body)
	pathNames := make([]string, len(parts))
	for i, part := range parts {
		pathNames[i] = extractPathAssignmentVariable(part)
	}
	var out []pipelineRow
	for _, row := range rows {
		current := []pipelineRow{row}
		for partIndex, part := range parts {
			if quantified, ok, err := parseQuantifiedPathMatch(ctx, strings.TrimSpace(part)); ok || err != nil {
				if err != nil {
					return nil, err
				}
				current, err = e.pipelineApplyQuantifiedPathMatch(ctx, current, quantified)
				if err != nil {
					return nil, err
				}
				continue
			}
			if len(edgeEndpointVariables(part)) == 0 {
				expanded, ok, err := e.pipelineApplyMatch(ctx, current, "MATCH "+part)
				if err != nil {
					return nil, err
				}
				if !ok {
					return nil, sharedClauseSyntaxError("Invalid MATCH pattern")
				}
				current = expanded
				continue
			}
			segments := mergePathSegments(normalizeAnonymousTraversalRelationships(strings.TrimSpace(part)))
			if len(segments) == 0 {
				return nil, sharedClauseSyntaxError("Expected a connected relationship pattern")
			}
			walks := make([]endpointWalk, len(current))
			for index, input := range current {
				walks[index].row = input
			}
			for _, segment := range segments {
				var expanded []endpointWalk
				for _, input := range walks {
					matches, err := e.endpointSegment(ctx, input, segment)
					if err != nil {
						return nil, err
					}
					expanded = append(expanded, matches...)
				}
				walks = expanded
			}
			name := pathNames[partIndex]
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
