// Package edgelink follows directed relationships between existing facts.
// The relationship IDs occupy typed adjacency slots in the caller's graph.
// Use stable, never reused database-local IDs and one transaction per operation.
package edgelink

import (
	"context"
	"errors"
	"maps"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	sourceKey = "sourceEdgeId"
	targetKey = "targetEdgeId"
)

// Link identifies two directed facts, even if they share no nodes or have
// parallel siblings. Properties must not contain sourceEdgeId or targetEdgeId.
//
// step := edgelink.Link{ID:"step1", Type:"PRECEDES", From:"e1", To:"e2"}
type Link struct {
	ID, From, To storage.EdgeID
	Type         string
	Properties   map[string]any
}

// Path retains the original direction on both incoming and outgoing reads.
// For example, path.Target.ID is always the destination relationship.
type Path struct {
	Source, Relation, Target *storage.Edge
}

// Create resolves the two visible relationships and writes a link
// through the same engine. For example, err := step.Create(ctx, tx).
// Use a transaction for a consistent view across calls. No cascading delete.
func (l Link) Create(ctx context.Context, g storage.Engine) error {
	if l.ID == "" || l.Type == "" || l.From == "" || l.To == "" || storage.CompositeDatabaseOf(g) != "" {
		return storage.ErrInvalidData
	}
	props := make(map[string]any, len(l.Properties))
	maps.Copy(props, l.Properties)
	for _, key := range []string{sourceKey, targetKey} {
		if _, exists := props[key]; exists {
			return storage.ErrInvalidData
		}
	}
	from, err := g.GetEdge(ctx, l.From)
	if err != nil {
		return err
	}
	to, err := g.GetEdge(ctx, l.To)
	if err != nil {
		return err
	}
	if from.Database != to.Database || from.ID != l.From || to.ID != l.To {
		return storage.ErrInvalidData
	}
	return g.CreateEdge(ctx, &storage.Edge{Database: from.Database, ID: l.ID, Type: l.Type, StartNode: storage.EdgeEndpointID(from.ID), EndNode: storage.EdgeEndpointID(to.ID), Properties: props})
}

// Read follows one typed hop, for example Read(ctx, graph, "e1", "PRECEDES", false).
// Set incoming to true to find predecessors. Invisible or absent endpoints and
// mixed endpoints cannot yield paths. Other read failures abort the hop.
func Read(ctx context.Context, g storage.Engine, seed storage.EdgeID, kind string, incoming bool) ([]Path, error) {
	if seed == "" || kind == "" || storage.CompositeDatabaseOf(g) != "" {
		return nil, storage.ErrInvalidData
	}
	origin, err := g.GetEdge(ctx, seed)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	req := storage.AdjacentEdgeRead{Node: storage.EdgeEndpointID(origin.ID), Types: []string{kind}}
	if incoming {
		req.Direction = storage.AdjacentIncoming
	}
	edges, err := g.ReadAdjacentEdges(ctx, req)
	if err != nil {
		return nil, err
	}
	var paths []Path
	for _, rel := range edges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		local, remote := rel.StartNode, rel.EndNode
		if incoming {
			local, remote = remote, local
		}
		id, ok := storage.ParseEdgeEndpointID(remote)
		if !ok || local != req.Node || rel.Database != origin.Database {
			continue
		}
		other, err := g.GetEdge(ctx, id)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		a, b := origin, other
		if incoming {
			a, b = b, a
		}
		if other.ID == id && other.Database == origin.Database {
			paths = append(paths, Path{a, rel, b})
		}
	}
	return paths, nil
}
