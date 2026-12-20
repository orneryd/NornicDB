// Package edgelink provides experimental relationship-to-relationship adjacency
// for embedded callers. Use a single caller-scoped database and stable, never
// reused local relationship IDs. A link is stored as an ordinary relationship
// between the two source nodes. Its two ID properties have ordinary graph
// visibility. Grant access to this projection separately from the facts.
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

// Create resolves the two visible relationships and writes the projection
// through the same engine. For example, err := step.Create(ctx, tx).
// Use a transaction for a consistent view across calls. No cascading delete.
func (l Link) Create(ctx context.Context, g storage.Engine) error {
	if l.ID == "" || l.Type == "" || l.From == "" || l.To == "" || storage.CompositeDatabaseOf(g) != "" {
		return storage.ErrInvalidData
	}
	props := make(map[string]any, len(l.Properties)+2)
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
	props[sourceKey], props[targetKey] = string(from.ID), string(to.ID)
	return g.CreateEdge(ctx, &storage.Edge{Database: from.Database, ID: l.ID, Type: l.Type, StartNode: from.StartNode, EndNode: to.StartNode, Properties: props})
}

// Read follows one typed hop, for example Read(ctx, graph, "e1", "PRECEDES", false).
// Set incoming to true to find predecessors. Invisible or absent endpoints and
// malformed projections cannot yield paths. Other read failures abort the hop.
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
	req := storage.AdjacentEdgeRead{Node: origin.StartNode, Types: []string{kind}}
	local, remote := sourceKey, targetKey
	if incoming {
		req.Direction = storage.AdjacentIncoming
		local, remote = remote, local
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
		id, _ := rel.Properties[remote].(string)
		if id == "" || rel.Properties[local] != string(origin.ID) {
			continue
		}
		other, err := g.GetEdge(ctx, storage.EdgeID(id))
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
		if string(other.ID) == id && a.StartIdentity() == rel.StartIdentity() && b.StartIdentity() == rel.EndIdentity() {
			paths = append(paths, Path{a, rel, b})
		}
	}
	return paths, nil
}
