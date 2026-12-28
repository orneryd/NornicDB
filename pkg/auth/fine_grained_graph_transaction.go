package auth

import (
	"context"
	"errors"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// transactionView is what the view of a transaction offers to a statement that writes,
// beside its reads and writes: what the statement has read counts at the commit, a
// second writer waits for the first, and one of two clients that MERGE a key makes it.
type transactionView interface {
	storage.MutationSourceRecorder
	storage.EntityWriteLocker
	storage.MergeNodePreparer
	NodeCommittedAfterSnapshot(ctx context.Context, id storage.NodeID) (bool, error)
	EdgeCommittedAfterSnapshot(ctx context.Context, id storage.EdgeID) (bool, error)
	EdgeCreateWasNoOp(id storage.EdgeID) bool
}

// fineGrainedTransactionGraph is fineGrainedGraph over the view of a transaction. It
// hands these on, and nothing that the user may not see: an image that a lock gives
// back is filtered like any other, and no error names a node or relationship, because it
// can be a hidden one.
type fineGrainedTransactionGraph struct {
	*fineGrainedGraph
	storage.MutationSourceRecorder
	transaction transactionView
}

var _ transactionView = (*fineGrainedTransactionGraph)(nil)

// newFineGrainedGraph is the view of engine for request.
func newFineGrainedGraph(engine storage.Engine, request *FineGrainedRequest, database string) storage.Engine {
	graph := &fineGrainedGraph{engine: engine, request: request, database: database, databaseID: request.DatabaseID(database)}
	transaction, ok := engine.(transactionView)
	if !ok {
		return graph
	}
	graph.reads = transaction
	return &fineGrainedTransactionGraph{fineGrainedGraph: graph, MutationSourceRecorder: transaction, transaction: transaction}
}

// fineGrainedGraphOf is the view that engine is, in either form.
func fineGrainedGraphOf(engine storage.Engine) (*fineGrainedGraph, bool) {
	switch view := engine.(type) {
	case *fineGrainedGraph:
		return view, true
	case *fineGrainedTransactionGraph:
		return view.fineGrainedGraph, true
	}
	return nil, false
}

// GraphSource is the engine that a view for fine-grained rights stands on, and engine
// itself when it is none. It sees everything: what is read from it for a user has to
// pass the view before the user gets it.
func GraphSource(engine storage.Engine) storage.Engine {
	if graph, ok := fineGrainedGraphOf(engine); ok {
		return graph.engine
	}
	return engine
}

// withoutHolder is err without the entity that it names.
func withoutHolder(err error) error {
	if errors.Is(err, storage.ErrConflict) {
		return storage.ErrConflict
	}
	return err
}

// readsForRights rest on nothing: the statement does not learn what they return.
var readsForRights = &storage.MutationReadScope{After: true}

// forRights is ctx for a read that only decides what the user may see or do.
func (g *fineGrainedGraph) forRights(ctx context.Context) context.Context {
	if g.reads == nil {
		return ctx
	}
	return storage.WithMutationReadScope(ctx, readsForRights)
}

// hide tells that the statement does not get an image.
func (g *fineGrainedGraph) hide(node *storage.Node, edge *storage.Edge) {
	if g.reads != nil {
		g.reads.HideMutationRead(node, edge)
	}
}

// hiddenNames are the properties that the view has left out, sorted. The nodes of a
// statement mostly lack the same ones: these share one list.
func (g *fineGrainedGraph) hiddenNames(stored, visible map[string]any) []string {
	if len(stored) == len(visible) {
		return nil
	}
	hidden := make([]string, 0, len(stored)-len(visible))
	for name := range stored {
		if _, shown := visible[name]; !shown {
			hidden = append(hidden, name)
		}
	}
	slices.Sort(hidden)
	if last := g.lastHidden.Load(); last != nil && slices.Equal(*last, hidden) {
		return *last
	}
	g.lastHidden.Store(&hidden)
	return hidden
}

// givenProperties tells the commit whether the user could read a property that an entity
// has only since it was read. It holds no more than the policy of the request.
type givenProperties struct {
	request              *FineGrainedRequest
	database, databaseID string
}

func (g *fineGrainedGraph) given() givenProperties {
	return givenProperties{request: g.request, database: g.database, databaseID: g.databaseID}
}

// ReadsProperty reports whether the user may read a property of an image.
func (given givenProperties) ReadsProperty(node *storage.Node, edge *storage.Edge, name string) bool {
	graph := &fineGrainedGraph{request: given.request, database: given.database, databaseID: given.databaseID}
	if edge != nil {
		target := graph.edgeResource(edge)
		target.Property = name
		return given.request.Access.Allows("graph.relationship.property.read", target)
	}
	target := graph.nodeResource(node)
	target.Property = name
	return given.request.Access.Allows("graph.node.property.read", target)
}

// BeginMutationReads begins the record of the transaction for a statement whose reads
// all pass this view.
func (g *fineGrainedTransactionGraph) BeginMutationReads(charge func(bytes int64)) (end func(ctx context.Context) error) {
	end = g.transaction.BeginMutationReads(charge)
	g.transaction.NarrowMutationReads()
	return end
}

// ProjectMutationPopulationNode applies the transaction's read view to a
// candidate used to validate the membership of a write's input. It does not
// hand the node to the query or register it as a delivered entity observation.
func ProjectMutationPopulationNode(graph storage.Engine, node *storage.Node) *storage.Node {
	if protected, ok := fineGrainedGraphOf(graph); ok {
		return protected.projectNode(node)
	}
	return node
}

// ProjectMutationPopulationEdge applies the normal relationship and endpoint
// read rights to a candidate from the cut readNode resolves. The candidate
// remains private to the validation of the write's input membership.
func ProjectMutationPopulationEdge(ctx context.Context, graph storage.Engine, edge *storage.Edge, readNode func(storage.NodeID) (*storage.Node, error)) (*storage.Edge, error) {
	if readNode == nil {
		if protected, ok := fineGrainedGraphOf(graph); ok {
			return protected.projectEdge(ctx, edge)
		}
		return edge, nil
	}
	return ProjectMutationPopulationEdgeAt(ctx, graph, edge, storage.MutationEndpointReader{Node: readNode})
}

// ProjectMutationPopulationEdgeAt resolves nested endpoints without re-entering
// the transaction that holds the comparison cut.
func ProjectMutationPopulationEdgeAt(ctx context.Context, graph storage.Engine, edge *storage.Edge, read storage.MutationEndpointReader) (*storage.Edge, error) {
	if protected, ok := fineGrainedGraphOf(graph); ok {
		if read.Node == nil {
			return nil, storage.ErrInvalidData
		}
		return protected.projectEdgeAt(ctx, edge, &read)
	}
	return edge, nil
}

// visibleNode is what the user may see of a node that a read returned, or nil.
func (g *fineGrainedGraph) visibleNode(node *storage.Node) *storage.Node {
	visible := g.projectNode(node)
	if visible == nil {
		g.hide(node, nil)
	} else if g.reads != nil {
		g.reads.NarrowMutationRead(node, nil, g.hiddenNames(node.Properties, visible.Properties), g.given())
	}
	return visible
}

// visibleEdge does so for a relationship.
func (g *fineGrainedGraph) visibleEdge(ctx context.Context, edge *storage.Edge) (*storage.Edge, error) {
	visible, err := g.projectEdge(ctx, edge)
	if visible == nil {
		g.hide(nil, edge)
	} else if g.reads != nil {
		g.reads.NarrowMutationRead(nil, edge, g.hiddenNames(edge.Properties, visible.Properties), g.given())
	}
	return visible, err
}

// LockNodeForWrite waits for another writer of the node. A node that the user may not
// see any more, once it has waited, is refused like one that has been deleted.
func (g *fineGrainedTransactionGraph) LockNodeForWrite(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	latest, err := g.transaction.LockNodeForWrite(ctx, id)
	if err != nil || latest == nil {
		return nil, withoutHolder(err)
	}
	if visible := g.projectNode(latest); visible != nil {
		return visible, nil
	}
	return nil, storage.ErrConflict
}

// LockEdgeForWrite does so for a relationship.
func (g *fineGrainedTransactionGraph) LockEdgeForWrite(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	latest, err := g.transaction.LockEdgeForWrite(ctx, id)
	if err != nil || latest == nil {
		return nil, withoutHolder(err)
	}
	visible, err := g.projectEdge(ctx, latest)
	if err == nil && visible == nil {
		err = storage.ErrConflict
	}
	return visible, err
}

// mayAwaitKeys reports whether a MERGE of the user may wait for another client that
// makes a node with the same unique key. The wait tells that the key is taken, also by a
// hidden node, so it needs what a CREATE of the key needs (writeUniquenessConstraints).
func (g *fineGrainedGraph) mayAwaitKeys(ctx context.Context, labels []string, properties map[string]any) (bool, error) {
	target := FineGrainedResource{Kind: FineGrainedNode, DatabaseID: g.databaseID, HomeDatabaseID: g.request.HomeDatabaseID, Types: labels}
	constraints, err := g.writeUniquenessConstraints(ctx, target)
	if err != nil {
		return false, err
	}
	for property := range properties {
		if !g.allowsConstrainedPropertyWrite(target, property, constraints) {
			return false, nil
		}
	}
	return true, nil
}

// PrepareMergeNode waits for another client that makes a node with the same unique key.
func (g *fineGrainedTransactionGraph) PrepareMergeNode(ctx context.Context, labels []string, properties map[string]any) error {
	if awaits, err := g.mayAwaitKeys(ctx, labels, properties); err != nil || !awaits {
		return err
	}
	return withoutHolder(g.transaction.PrepareMergeNode(ctx, labels, properties))
}

// PrepareMergeNodeForWrite does so for a MERGE that writes what it finds.
func (g *fineGrainedTransactionGraph) PrepareMergeNodeForWrite(ctx context.Context, labels []string, properties map[string]any) error {
	if awaits, err := g.mayAwaitKeys(ctx, labels, properties); err != nil || !awaits {
		return err
	}
	return withoutHolder(g.transaction.PrepareMergeNodeForWrite(ctx, labels, properties))
}

// NodeCommittedAfterSnapshot is asked for a node that the statement holds.
func (g *fineGrainedTransactionGraph) NodeCommittedAfterSnapshot(ctx context.Context, id storage.NodeID) (bool, error) {
	return g.transaction.NodeCommittedAfterSnapshot(ctx, id)
}

// EdgeCommittedAfterSnapshot is asked for a relationship that the statement holds.
func (g *fineGrainedTransactionGraph) EdgeCommittedAfterSnapshot(ctx context.Context, id storage.EdgeID) (bool, error) {
	return g.transaction.EdgeCommittedAfterSnapshot(ctx, id)
}

// EdgeCreateWasNoOp is asked for a relationship that the statement has made.
func (g *fineGrainedTransactionGraph) EdgeCreateWasNoOp(id storage.EdgeID) bool {
	return g.transaction.EdgeCreateWasNoOp(id)
}
