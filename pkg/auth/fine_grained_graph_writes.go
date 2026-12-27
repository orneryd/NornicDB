package auth

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

func newlyCreated(entities *sync.Map, id any, stamp time.Time) bool {
	prior, ok := entities.Load(id)
	return ok && prior.(time.Time).Equal(stamp)
}

func (g *fineGrainedGraph) allowNodeCreate(ctx context.Context, node *storage.Node) error {
	if node == nil {
		return storage.ErrInvalidData
	}
	target := FineGrainedResource{Kind: FineGrainedNode, DatabaseID: g.databaseID, HomeDatabaseID: g.request.HomeDatabaseID, Types: node.Labels, CreatingEntity: true}
	if !g.request.Access.Allows("graph.node.create", target) {
		return ErrFineGrainedForbidden
	}
	for _, label := range node.Labels {
		perLabel := target
		perLabel.Types = []string{label}
		if !g.request.Access.Allows("graph.node.create", perLabel) {
			return ErrFineGrainedForbidden
		}
	}
	if err := g.requireGraphTokens(node.Labels, nil); err != nil {
		return err
	}
	if err := g.authorizeCreateProperties(ctx, target, node.Properties); err != nil {
		return err
	}
	if (len(node.NamedEmbeddings) != 0 || len(node.ChunkEmbeddings) != 0) &&
		!g.request.Access.Allows("graph.node.embedding.create", target) {
		return ErrFineGrainedForbidden
	}
	return nil
}

func (g *fineGrainedGraph) CreateNode(ctx context.Context, node *storage.Node) (storage.NodeID, error) {
	ctx = storage.WithConstraintAdmission(ctx, ErrFineGrainedForbidden)
	if err := g.allowNodeCreate(ctx, node); err != nil {
		return "", err
	}
	id, err := g.engine.CreateNode(ctx, node)
	if err == nil {
		g.createdNodes.Store(id, node.CreatedAt)
	}
	return id, err
}

func (g *fineGrainedGraph) allowEdgeCreate(ctx context.Context, edge *storage.Edge, batch map[storage.EdgeID]*storage.Edge) error {
	if edge == nil {
		return storage.ErrInvalidData
	}
	target := FineGrainedResource{Kind: FineGrainedRelationship, DatabaseID: g.databaseID, HomeDatabaseID: g.request.HomeDatabaseID, Types: []string{edge.Type}, CreatingEntity: true}
	if !g.request.Access.Allows("graph.relationship.create", target) {
		return ErrFineGrainedForbidden
	}
	if err := g.requireGraphTokens(nil, []string{edge.Type}); err != nil {
		return err
	}
	if err := g.authorizeCreateProperties(ctx, target, edge.Properties); err != nil {
		return err
	}
	for _, id := range [...]storage.NodeID{edge.StartNode, edge.EndNode} {
		if rel, ok := storage.ParseEdgeEndpointID(id); ok {
			// Earlier batch members already passed endpoint authorization.
			// The referencing write still requires permission to traverse them.
			if prior := batch[rel]; prior != nil {
				if !g.request.Access.Allows("graph.relationship.traverse", g.edgeResource(prior)) {
					return storage.ErrNotFound
				}
				continue
			}
			if _, err := g.GetEdge(ctx, rel); err != nil {
				return err
			}
			continue
		}
		node, err := g.engine.GetNode(g.forRights(ctx), id)
		if err != nil {
			return err
		}
		if !newlyCreated(&g.createdNodes, node.ID, node.CreatedAt) &&
			!g.request.Access.Allows("graph.node.traverse", g.nodeResource(node)) {
			return storage.ErrNotFound
		}
	}
	return nil
}

func (g *fineGrainedGraph) CreateEdge(ctx context.Context, edge *storage.Edge) error {
	ctx = storage.WithConstraintAdmission(ctx, ErrFineGrainedForbidden)
	if err := g.allowEdgeCreate(ctx, edge, nil); err != nil {
		return err
	}
	if err := g.engine.CreateEdge(ctx, edge); err != nil {
		return err
	}
	g.createdEdges.Store(edge.ID, edge.CreatedAt)
	return nil
}

func (g *fineGrainedGraph) requireGraphTokens(labels, types []string) error {
	schema := g.engine.GetSchema()
	if schema == nil {
		return ErrFineGrainedForbidden
	}
	if (!schema.KnowsGraphTokens(labels, nil) && !g.request.AllowsDatabase("database.token.label.create", g.database, "")) ||
		(!schema.KnowsGraphTokens(nil, types) && !g.request.AllowsDatabase("database.token.relationship_type.create", g.database, "")) {
		return ErrFineGrainedForbidden
	}
	return nil
}

func (g *fineGrainedGraph) authorizeCreateProperties(ctx context.Context, target FineGrainedResource, properties map[string]any) error {
	if len(properties) == 0 {
		return nil
	}
	readAction, writeAction := propertyActions(target.Kind)
	canCreateName := g.request.AllowsDatabaseIdentity("database.token.property.create", target.DatabaseID, "")
	constraints, err := g.writeUniquenessConstraints(ctx, target)
	if err != nil {
		return err
	}
	for key, value := range properties {
		if value == nil {
			continue
		}
		target.Property = key
		if !g.allowsPropertyWrite(readAction, writeAction, target, canCreateName, true) ||
			!g.allowsConstrainedPropertyWrite(target, key, constraints) {
			return ErrFineGrainedForbidden
		}
	}
	return nil
}

func propertyActions(kind FineGrainedResourceKind) (read, write string) {
	if kind == FineGrainedRelationship {
		return "graph.relationship.property.read", "graph.relationship.property.set"
	}
	return "graph.node.property.read", "graph.node.property.set"
}

// A uniqueness check can reveal whether another entity holds a value even
// when its diagnostic is redacted. Read only schema metadata here, before any
// write reaches the constraint validator.
func (g *fineGrainedGraph) writeUniquenessConstraints(ctx context.Context, target FineGrainedResource) ([]storage.Constraint, error) {
	schema := g.engine.GetSchema()
	if schema == nil {
		return nil, ErrFineGrainedForbidden
	}
	constraints, err := schema.GetConstraintsForLabels(ctx, target.Types, storage.ConstraintUnique, storage.ConstraintNodeKey, storage.ConstraintRelationshipKey)
	if err != nil {
		return nil, err
	}
	kind := storage.ConstraintEntityNode
	if target.Kind == FineGrainedRelationship {
		kind = storage.ConstraintEntityRelationship
	}
	storage.RecordConstraintAdmission(ctx, kind, target.Types, constraints)
	return constraints, nil
}

func (g *fineGrainedGraph) allowsConstrainedPropertyWrite(target FineGrainedResource, property string, constraints []storage.Constraint) bool {
	entityType := storage.ConstraintEntityNode
	if target.Kind == FineGrainedRelationship {
		entityType = storage.ConstraintEntityRelationship
	}
	for _, constraint := range constraints {
		if constraint.EffectiveEntityType() != entityType || !slices.Contains(constraint.Properties, property) {
			continue
		}
		if !g.readsConstraintProperties(target, constraint) {
			return false
		}
	}
	return true
}

// A composite key can reveal an unreadable sibling even when the written
// member itself is readable.
func (g *fineGrainedGraph) readsConstraintProperties(target FineGrainedResource, constraint storage.Constraint) bool {
	readAction, _ := propertyActions(target.Kind)
	traverseAction := "graph.node.traverse"
	if target.Kind == FineGrainedRelationship {
		// A competing value can belong to a link with ancestors of any
		// type. Decide from grants alone, before checking the value.
		if !g.canTraverseAllEndpoints() {
			return false
		}
		traverseAction = "graph.relationship.traverse"
	}
	if !g.request.Access.allowsConstraintPopulation(traverseAction, target, constraint.Label, "") {
		return false
	}
	for _, member := range constraint.Properties {
		target.Property = member
		if !g.request.Access.allowsConstraintPopulation(readAction, target, constraint.Label, member) {
			return false
		}
	}
	return true
}

// Adding a label can place existing, unreadable properties under a uniqueness
// rule without an explicit property edit. Check the resulting property image
// before the label update reaches storage.
func (g *fineGrainedGraph) authorizeUniqueLabelAddition(ctx context.Context, target FineGrainedResource, labels []string, properties map[string]any) error {
	for _, label := range labels {
		if slices.Contains(target.Types, label) {
			continue
		}
		labelTarget := target
		labelTarget.Types = []string{label}
		labelTarget.EntityProperties = properties
		constraints, err := g.writeUniquenessConstraints(ctx, labelTarget)
		if err != nil {
			return err
		}
		for _, constraint := range constraints {
			if constraint.EffectiveEntityType() != storage.ConstraintEntityNode {
				continue
			}
			complete := true
			for _, member := range constraint.Properties {
				if properties[member] == nil {
					complete = false
					break
				}
			}
			if !complete {
				continue
			}
			if !g.readsConstraintProperties(labelTarget, constraint) {
				return ErrFineGrainedForbidden
			}
		}
	}
	return nil
}

// Check read authorization before looking up a name so an unreadable key has
// the same write denial whether or not the database has registered it.
func (g *fineGrainedGraph) allowsPropertyWrite(readAction, writeAction string, target FineGrainedResource, canCreateName, setValue bool) bool {
	return g.request.Access.Allows(writeAction, target) &&
		(canCreateName || g.request.Access.Allows(readAction, target) &&
			(!setValue || storage.KnowsPropertyName(g.engine, target.Property)))
}

// applyPropertyEdit checks the change against the authorized image that could
// have produced it, then applies the change to a copy of the stored image.
// Unobserved properties survive updates that never supplied those properties.
func (g *fineGrainedGraph) applyPropertyEdit(ctx context.Context, target FineGrainedResource, visible, after map[string]any, intent storage.PropertyWriteIntent) (map[string]any, error) {
	readAction, writeAction := propertyActions(target.Kind)
	canCreateName := g.request.AllowsDatabaseIdentity("database.token.property.create", target.DatabaseID, "")
	var constraints []storage.Constraint
	if len(intent.Keys) != 0 || intent.Replace || !reflect.DeepEqual(visible, after) {
		var err error
		constraints, err = g.writeUniquenessConstraints(ctx, target)
		if err != nil {
			return nil, err
		}
	}
	merged := make(map[string]any, len(target.EntityProperties))
	maps.Copy(merged, target.EntityProperties)
	for key, set := range intent.Keys {
		target.Property = key
		if !g.allowsPropertyWrite(readAction, writeAction, target, canCreateName, set) ||
			!g.allowsConstrainedPropertyWrite(target, key, constraints) {
			return nil, ErrFineGrainedForbidden
		}
		if _, retained := after[key]; !retained {
			delete(merged, key)
		}
	}
	if intent.Replace {
		for key := range merged {
			if _, retained := after[key]; retained {
				continue
			}
			target.Property = key
			// An omitted unreadable name must not affect the outcome of a
			// replacement by a caller who cannot create property names.
			if !canCreateName && !g.request.Access.Allows(readAction, target) {
				continue
			}
			if !g.request.Access.Allows(writeAction, target) ||
				!g.allowsConstrainedPropertyWrite(target, key, constraints) {
				return nil, ErrFineGrainedForbidden
			}
			delete(merged, key)
		}
	}
	if !intent.Replace {
		for key := range visible {
			if _, retained := after[key]; retained {
				continue
			}
			target.Property = key
			if !g.allowsPropertyWrite(readAction, writeAction, target, canCreateName, false) ||
				!g.allowsConstrainedPropertyWrite(target, key, constraints) {
				return nil, ErrFineGrainedForbidden
			}
			delete(merged, key)
		}
	}
	for key, next := range after {
		if prior, observed := visible[key]; observed && reflect.DeepEqual(prior, next) {
			continue
		}
		target.Property = key
		if !g.allowsPropertyWrite(readAction, writeAction, target, canCreateName, next != nil) ||
			!g.allowsConstrainedPropertyWrite(target, key, constraints) {
			return nil, ErrFineGrainedForbidden
		}
		merged[key] = next
	}
	return merged, nil
}

func (g *fineGrainedGraph) allowLabelChanges(target FineGrainedResource, labels []string) bool {
	prior := target.Types
	for _, label := range prior {
		if !slices.Contains(labels, label) {
			target.Types = []string{label}
			if !g.request.Access.Allows("graph.node.label.remove", target) {
				return false
			}
		}
	}
	for _, label := range labels {
		if !slices.Contains(prior, label) {
			target.Types = []string{label}
			if !g.request.Access.Allows("graph.node.label.add", target) || g.requireGraphTokens([]string{label}, nil) != nil {
				return false
			}
		}
	}
	return true
}

type graphPropertyImage struct {
	createdAt, updatedAt *time.Time
	properties           *map[string]any
}

func graphPropertyFields[T storage.Node | storage.Edge](entity *T) graphPropertyImage {
	switch typed := any(entity).(type) {
	case *storage.Node:
		return graphPropertyImage{&typed.CreatedAt, &typed.UpdatedAt, &typed.Properties}
	case *storage.Edge:
		return graphPropertyImage{&typed.CreatedAt, &typed.UpdatedAt, &typed.Properties}
	}
	panic("unknown graph property image")
}

type graphUpdateOperations[T storage.Node | storage.Edge] struct {
	load      func(context.Context, *T) (*T, error)
	authorize func(context.Context, *T, *T, *T) (*T, FineGrainedResource, error)
	complete  func(*T, *T, *T, FineGrainedResource) error
	persist   func(context.Context, *T, *T) error
}

// updateAuthorizedGraphEntity admits the write, checks the observed image,
// and carries the statement timestamp into the authorized copy before saving.
func updateAuthorizedGraphEntity[T storage.Node | storage.Edge](ctx context.Context, g *fineGrainedGraph,
	before, submitted *T, writes storage.PropertyWriteIntent, operations graphUpdateOperations[T],
) error {
	if submitted == nil {
		return storage.ErrInvalidData
	}
	stored, err := operations.load(ctx, submitted)
	if err != nil {
		return err
	}
	visible, target, err := operations.authorize(ctx, before, stored, submitted)
	if err != nil {
		return err
	}
	updated := *stored
	current, readable := graphPropertyFields(&updated), graphPropertyFields(visible)
	if before != nil {
		observed := graphPropertyFields(before)
		if !observed.createdAt.Equal(*current.createdAt) || !observed.updatedAt.Equal(*current.updatedAt) ||
			!reflect.DeepEqual(*observed.properties, *readable.properties) {
			return storage.ErrConflict
		}
	}
	after := graphPropertyFields(submitted)
	merged, err := g.applyPropertyEdit(ctx, target, *readable.properties, *after.properties, writes)
	if err != nil {
		return err
	}
	*current.properties, *current.updatedAt = merged, *after.updatedAt
	if operations.complete != nil {
		if err := operations.complete(&updated, visible, submitted, target); err != nil {
			return err
		}
	}
	return operations.persist(ctx, stored, &updated)
}

func (g *fineGrainedGraph) UpdateNode(ctx context.Context, request storage.NodeUpdateRequest) error {
	ctx = storage.WithConstraintAdmission(ctx, ErrFineGrainedForbidden)
	return updateAuthorizedGraphEntity(ctx, g, request.Before, request.After, request.PropertyWrites, graphUpdateOperations[storage.Node]{
		load: func(ctx context.Context, submitted *storage.Node) (*storage.Node, error) {
			return g.engine.GetNode(g.forRights(ctx), submitted.ID)
		},
		authorize: g.authorizeNodeUpdate,
		complete: func(updated, visible, submitted *storage.Node, target FineGrainedResource) error {
			if err := g.authorizeUniqueLabelAddition(ctx, target, submitted.Labels, updated.Properties); err != nil {
				return err
			}
			updated.Labels = submitted.Labels
			if !reflect.DeepEqual(visible.NamedEmbeddings, submitted.NamedEmbeddings) ||
				!reflect.DeepEqual(visible.ChunkEmbeddings, submitted.ChunkEmbeddings) {
				if !g.request.Access.Allows("graph.node.embedding.set", target) ||
					!g.request.Access.Allows("graph.node.embedding.read", target) {
					return ErrFineGrainedForbidden
				}
				updated.NamedEmbeddings, updated.ChunkEmbeddings = submitted.NamedEmbeddings, submitted.ChunkEmbeddings
			}
			return nil
		},
		persist: func(ctx context.Context, stored, updated *storage.Node) error {
			request.Before, request.After, request.PropertyWrites = stored, updated, storage.PropertyWriteIntent{}
			return g.engine.UpdateNode(ctx, request)
		},
	})
}

func (g *fineGrainedGraph) authorizeNodeUpdate(_ context.Context, before, stored, submitted *storage.Node) (*storage.Node, FineGrainedResource, error) {
	target := g.nodeResource(stored)
	visible := g.projectNode(stored)
	if newlyCreated(&g.createdNodes, stored.ID, stored.CreatedAt) {
		visible = stored
	}
	if visible == nil || !g.allowLabelChanges(target, submitted.Labels) {
		return nil, target, ErrFineGrainedForbidden
	}
	if before != nil && !slices.Equal(before.Labels, stored.Labels) {
		return nil, target, storage.ErrConflict
	}
	return visible, target, nil
}

func (g *fineGrainedGraph) UpdateEdge(ctx context.Context, request storage.EdgeUpdateRequest) error {
	ctx = storage.WithConstraintAdmission(ctx, ErrFineGrainedForbidden)
	return updateAuthorizedGraphEntity(ctx, g, request.Before, request.After, request.PropertyWrites, graphUpdateOperations[storage.Edge]{
		load: func(ctx context.Context, submitted *storage.Edge) (*storage.Edge, error) {
			return g.engine.GetEdge(g.forRights(ctx), submitted.ID)
		},
		authorize: g.authorizeEdgeUpdate,
		persist: func(ctx context.Context, stored, updated *storage.Edge) error {
			request.Before, request.After, request.PropertyWrites = stored, updated, storage.PropertyWriteIntent{}
			return g.engine.UpdateEdge(ctx, request)
		},
	})
}

func (g *fineGrainedGraph) authorizeEdgeUpdate(ctx context.Context, _, stored, submitted *storage.Edge) (*storage.Edge, FineGrainedResource, error) {
	visible, err := g.projectEdge(ctx, stored)
	if err != nil {
		return nil, FineGrainedResource{}, err
	}
	if newlyCreated(&g.createdEdges, stored.ID, stored.CreatedAt) {
		visible = stored
	}
	if visible == nil || submitted.Type != stored.Type ||
		submitted.StartNode != stored.StartNode || submitted.EndNode != stored.EndNode {
		return nil, FineGrainedResource{}, ErrFineGrainedForbidden
	}
	return visible, g.edgeResource(stored), nil
}

func (g *fineGrainedGraph) allowEdgeDelete(ctx context.Context, edge *storage.Edge) error {
	visible, err := g.projectEdge(ctx, edge)
	if err != nil {
		return err
	}
	if (visible == nil && !newlyCreated(&g.createdEdges, edge.ID, edge.CreatedAt)) ||
		!g.request.Access.Allows("graph.relationship.delete", g.edgeResource(edge)) {
		return ErrFineGrainedForbidden
	}
	return nil
}

func (g *fineGrainedGraph) canTraverseAllEndpoints() bool {
	return g.request.Access.AllowsEntireGraphAction("graph.node.traverse", g.databaseID, g.request.HomeDatabaseID) &&
		g.request.Access.AllowsEntireGraphAction("graph.relationship.traverse", g.databaseID, g.request.HomeDatabaseID)
}

// A dependency can be outside the visible graph. Do not expose its existence
// in a storage diagnostic, including when a node deletion cascades to edges.
func (g *fineGrainedGraph) deletionResult(err error) error {
	if errors.Is(err, storage.ErrRelationshipReferenced) && !g.canTraverseAllEndpoints() {
		return ErrFineGrainedForbidden
	}
	return err
}

func (g *fineGrainedGraph) validateNodeDeletion(ctx context.Context, id storage.NodeID, mode storage.NodeDeletionMode) error {
	node, err := g.engine.GetNode(g.forRights(ctx), id)
	if err != nil {
		return err
	}
	target := g.nodeResource(node)
	if (!newlyCreated(&g.createdNodes, node.ID, node.CreatedAt) && !g.request.Access.Allows("graph.node.traverse", target)) ||
		!g.request.Access.Allows("graph.node.delete", target) {
		return ErrFineGrainedForbidden
	}
	if mode == storage.CascadeEdges {
		var edges []*storage.Edge
		var err error
		if lister, ok := g.engine.(storage.IncidentEdgeLister); ok {
			edges, err = lister.IncidentEdges(g.forRights(ctx), id)
		} else {
			edges, err = g.engine.ReadAdjacentEdges(g.forRights(ctx), storage.AdjacentEdgeRead{Direction: storage.AdjacentBoth, Node: id})
		}
		if err != nil {
			return err
		}
		for _, edge := range edges {
			if err := g.allowEdgeDelete(ctx, edge); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *fineGrainedGraph) DeleteNode(ctx context.Context, id storage.NodeID) error {
	return g.DeleteGraphNode(ctx, id, storage.CascadeEdges)
}

func (g *fineGrainedGraph) DeleteGraphNode(ctx context.Context, id storage.NodeID, mode storage.NodeDeletionMode) error {
	if err := g.validateNodeDeletion(ctx, id, mode); err != nil {
		return err
	}
	if owner, ok := g.engine.(interface {
		DeleteGraphNode(context.Context, storage.NodeID, storage.NodeDeletionMode) error
	}); ok {
		return g.deletionResult(owner.DeleteGraphNode(ctx, id, mode))
	}
	if mode != storage.CascadeEdges {
		return ErrFineGrainedForbidden
	}
	return g.deletionResult(g.engine.DeleteNode(ctx, id))
}

func (g *fineGrainedGraph) DeleteEdge(ctx context.Context, id storage.EdgeID) error {
	edge, err := g.engine.GetEdge(g.forRights(ctx), id)
	if err != nil {
		return err
	}
	if err := g.allowEdgeDelete(ctx, edge); err != nil {
		return err
	}
	return g.deletionResult(g.engine.DeleteEdge(ctx, id))
}

func (g *fineGrainedGraph) BulkCreateNodes(ctx context.Context, nodes []*storage.Node) error {
	ctx = storage.WithConstraintAdmission(ctx, ErrFineGrainedForbidden)
	for _, node := range nodes {
		if err := g.allowNodeCreate(ctx, node); err != nil {
			return err
		}
	}
	if err := g.engine.BulkCreateNodes(ctx, nodes); err != nil {
		return err
	}
	for _, node := range nodes {
		g.createdNodes.Store(node.ID, node.CreatedAt)
	}
	return nil
}

func (g *fineGrainedGraph) BulkCreateEdges(ctx context.Context, edges []*storage.Edge) error {
	ctx = storage.WithConstraintAdmission(ctx, ErrFineGrainedForbidden)
	batch := make(map[storage.EdgeID]*storage.Edge, len(edges))
	for _, edge := range edges {
		if err := g.allowEdgeCreate(ctx, edge, batch); err != nil {
			return err
		}
		batch[edge.ID] = edge
	}
	if err := g.engine.BulkCreateEdges(ctx, edges); err != nil {
		return err
	}
	for _, edge := range edges {
		g.createdEdges.Store(edge.ID, edge.CreatedAt)
	}
	return nil
}

func (g *fineGrainedGraph) BulkDeleteNodes(ctx context.Context, ids []storage.NodeID) error {
	for _, id := range ids {
		if err := g.validateNodeDeletion(ctx, id, storage.CascadeEdges); err != nil {
			return err
		}
	}
	return g.deletionResult(g.engine.BulkDeleteNodes(ctx, ids))
}

func (g *fineGrainedGraph) BulkDeleteEdges(ctx context.Context, ids []storage.EdgeID) error {
	for _, id := range ids {
		edge, err := g.engine.GetEdge(g.forRights(ctx), id)
		if err != nil {
			return err
		}
		if err := g.allowEdgeDelete(ctx, edge); err != nil {
			return err
		}
	}
	return g.deletionResult(g.engine.BulkDeleteEdges(ctx, ids))
}
