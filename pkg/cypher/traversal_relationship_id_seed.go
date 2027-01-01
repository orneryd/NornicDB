package cypher

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// relationshipIDSeedEdge resolves a one-hop match whose WHERE pins its
// relationship by id(r) or elementId(r) (idEqualityLookup), such as
// MATCH ()-[r]->() WHERE elementId(r) = $id, to that relationship. The
// traversal then starts from the relationship's own endpoints
// (pinRelationshipSeeds) and walks only it, instead of listing the
// start node's whole adjacency. none is true when no such relationship can
// match (it doesn't exist, or has another type); ok is false for any other
// shape.
//
// The WHERE is read first: a match runs this once per row, and a WHERE that
// compares no id (or no WHERE at all) pins nothing whatever the pattern is,
// so the pattern is not read for it.
func (e *StorageExecutor) relationshipIDSeedEdge(ctx context.Context, pattern, whereClause string, terms ...string) (edge *storage.Edge, none, ok bool) {
	if strings.TrimSpace(whereClause) == "" {
		return nil, false, false
	}
	if viewport, active := TemporalViewportFromContext(ctx); active && viewport.Enabled() {
		return nil, false, false
	}
	if len(terms) == 0 {
		terms = splitTopLevelAndConjuncts(ctx, whereClause)
	}
	// Only the first eligible relationship equality can provide the pin.
	// Other terms still run in the original WHERE after the lookup.
	var match *TraversalMatch
	var lookupID string
	var empty, matched bool
	for _, term := range terms {
		variable, id, absent, eligible := e.idEqualityLookup(ctx, nodeSeekPlanFor(ctx, term, "").wholeIDEquality(ctx), "5")
		if !eligible {
			continue
		}
		if match == nil {
			match = e.parseTraversalPattern(ctx, pattern)
			if match == nil || match.IsChained || match.Relationship.VariableLength || match.Relationship.MinHops != 1 || match.Relationship.MaxHops != 1 {
				return nil, false, false
			}
		}
		if variable == match.Relationship.Variable {
			lookupID, empty, matched = id, absent, true
			break
		}
	}
	if !matched {
		return nil, false, false
	}
	if empty {
		return nil, true, true
	}
	// An ID that a statement gives can be any text: one that cannot be read names nothing.
	edge, _ = e.relationshipToWalk(ctx, lookupID, match)
	return edge, edge == nil, true
}

// boundRelationshipEdge is the relationship that row has for a pattern of one step, which is
// then walked from its own ends like one that the WHERE names. Only its identity counts: the
// row can hold it as it was before the statement changed or deleted it. none and ok are those
// of relationshipIDSeedEdge.
func (e *StorageExecutor) boundRelationshipEdge(ctx context.Context, match *TraversalMatch, row pipelineRow) (edge *storage.Edge, none, ok bool) {
	if match == nil || match.IsChained || match.Relationship.VariableLength || match.Relationship.MinHops != 1 || match.Relationship.MaxHops != 1 {
		return nil, false, false
	}
	if viewport, _ := TemporalViewportFromContext(ctx); viewport.Enabled() {
		return nil, false, false
	}
	held, bound := row[match.Relationship.Variable].(*storage.Edge)
	if !bound || held == nil {
		return nil, false, false
	}
	lookupID, here := held.Identity().LookupID(e.getStorage(ctx), "5")
	if !here {
		return nil, false, false
	}
	edge, err := e.relationshipToWalk(ctx, lookupID, match)
	if err != nil {
		recordExpressionFailure(ctx, err)
	}
	return edge, edge == nil, true
}

// relationshipToWalk reads the one relationship that match may walk as the statement sees it
// now. It is nil when there is none with this ID, or when it has another type.
func (e *StorageExecutor) relationshipToWalk(ctx context.Context, lookupID string, match *TraversalMatch) (*storage.Edge, error) {
	edge, err := e.getStorage(ctx).GetEdge(ctx, storage.EdgeID(lookupID))
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil || edge == nil || len(match.Relationship.Types) > 0 && !slices.Contains(match.Relationship.Types, edge.Type) {
		return nil, err
	}
	return edge, nil
}

// pinRelationshipSeeds groups non-unique postings by oriented source so a
// walk never enumerates unrelated edges or scans all postings per endpoint.
// Read each unbound source once, in first-seen order. An end-bound walk runs
// in reverse. An undirected self-loop contributes only one step.
func (e *StorageExecutor) pinRelationshipSeeds(ctx context.Context, edges []*storage.Edge, match *TraversalMatch, unbound, reverse bool) ([]*storage.Node, error) {
	if len(edges) == 1 {
		match.pinnedRelationship = edges[0]
		if !unbound {
			return nil, nil
		}
	} else {
		match.pinnedByStart = make(map[storage.EntityIdentity][]*storage.Edge)
	}
	direction := match.Relationship.Direction
	if reverse {
		direction = reverseDirection(direction)
	}
	var nodes []*storage.Node
	reader := e.newRelationshipEndpointReader(e.getStorage(ctx))
	add := func(identity storage.EntityIdentity, edge *storage.Edge) error {
		if match.pinnedByStart != nil {
			prior := match.pinnedByStart[identity]
			match.pinnedByStart[identity] = append(prior, edge)
			if len(prior) > 0 || !unbound {
				return nil
			}
		}
		id, valid := identity.NodeLookupID(reader.store)
		if !valid {
			return nil
		}
		if match.startRelationship {
			// The endpoint walk will fetch and authorize the original relationship
			// when it reaches this source. A mixed posting may name a node instead.
			if relID, ok := storage.ParseEdgeEndpointID(id); ok {
				nodes = append(nodes, relationshipDescriptor(&storage.Edge{ID: relID, Database: identity.Database}))
			}
			return nil
		}
		node, err := reader.readRetained(ctx, id, nil)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				return nil
			}
			return err
		}
		if node != nil && e.matchesEndPattern(node, &match.StartNode) {
			nodes = append(nodes, node)
		}
		return nil
	}
	for _, edge := range edges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		start, end := edge.StartIdentity(), edge.EndIdentity()
		if direction == "incoming" {
			start = end
		}
		if err := add(start, edge); err != nil {
			return nil, err
		}
		if direction == "both" && start != end {
			if err := add(end, edge); err != nil {
				return nil, err
			}
		}
	}
	return nodes, nil
}
