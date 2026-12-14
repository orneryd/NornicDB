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
func (e *StorageExecutor) relationshipIDSeedEdge(ctx context.Context, pattern, whereClause string) (edge *storage.Edge, none, ok bool) {
	if strings.TrimSpace(whereClause) == "" {
		return nil, false, false
	}
	if viewport, active := TemporalViewportFromContext(ctx); active && viewport.Enabled() {
		return nil, false, false
	}
	type idPin struct {
		variable, id string
		empty        bool
	}
	var pins []idPin
	for _, term := range splitTopLevelAndConjuncts(ctx, whereClause) {
		if variable, id, empty, eligible := e.idEqualityLookup(ctx, unwrapOuterParens(strings.TrimSpace(term)), "5"); eligible {
			pins = append(pins, idPin{variable: variable, id: id, empty: empty})
		}
	}
	if len(pins) == 0 {
		return nil, false, false
	}
	match := e.parseTraversalPattern(ctx, pattern)
	if match == nil || match.IsChained {
		return nil, false, false
	}
	relationship := match.Relationship
	if relationship.VariableLength || relationship.MinHops != 1 || relationship.MaxHops != 1 {
		return nil, false, false
	}
	var lookupID string
	var empty, matched bool
	for _, pin := range pins {
		if pin.variable == relationship.Variable {
			lookupID, empty, matched = pin.id, pin.empty, true
			break
		}
	}
	if !matched {
		return nil, false, false
	}
	if empty {
		return nil, true, true
	}
	edge, err := e.getStorage(ctx).GetEdge(ctx, storage.EdgeID(lookupID))
	if err != nil || edge == nil {
		return nil, true, true
	}
	if len(relationship.Types) > 0 && !slices.Contains(relationship.Types, edge.Type) {
		return nil, true, true
	}
	return edge, false, true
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
