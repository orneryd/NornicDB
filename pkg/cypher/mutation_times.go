package cypher

import (
	"context"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// mutateNodeWithObservation advances a user mutation's version time and sends
// its immutable pre-mutation image through the canonical storage update API.
// Callers own property/label rollback; this helper restores only the timestamp.
func mutateNodeWithObservation(ctx context.Context, store storage.Engine, before, node *storage.Node, intent ...storage.PropertyWriteIntent) error {
	if node == nil {
		return store.UpdateNode(ctx, storage.NodeUpdateRequest{Before: before})
	}
	previous := node.UpdatedAt
	node.UpdatedAt = time.Now()
	// Cypher property and label writes do not edit named vector fields. Query
	// rows omit their payloads, so carry them from the transaction's predecessor.
	updateRequest := storage.NodeUpdateRequest{Before: before, After: node, PreserveStoredNamedEmbeddings: true}
	if len(intent) > 0 {
		updateRequest.PropertyWrites = intent[0]
	}
	if err := store.UpdateNode(ctx, updateRequest); err != nil {
		node.UpdatedAt = previous
		return err
	}
	statementImagesOf(ctx).changedNode(node)
	return nil
}

// mutateEdgeWithObservation stores edge as an update observed from before, as
// mutateNodeWithObservation does for a node.
func mutateEdgeWithObservation(ctx context.Context, store storage.Engine, before, edge *storage.Edge, intent ...storage.PropertyWriteIntent) error {
	if edge == nil {
		return store.UpdateEdge(ctx, storage.EdgeUpdateRequest{Before: before})
	}
	previous := edge.UpdatedAt
	edge.UpdatedAt = time.Now()
	updateRequest := storage.EdgeUpdateRequest{Before: before, After: edge}
	if len(intent) > 0 {
		updateRequest.PropertyWrites = intent[0]
	}
	if err := store.UpdateEdge(ctx, updateRequest); err != nil {
		edge.UpdatedAt = previous
		return err
	}
	statementImagesOf(ctx).changedEdge(edge)
	return nil
}

// observeNode copies the record header. Before editing shared maps or slices,
// the caller must detach the changed fields or bind existing rollback copies.
func observeNode(node *storage.Node) *storage.Node {
	if node == nil {
		return nil
	}
	observed := *node
	return &observed
}

// observeEdge returns the image of edge as it is now, as observeNode does.
func observeEdge(edge *storage.Edge) *storage.Edge {
	if edge == nil {
		return nil
	}
	observed := *edge
	return &observed
}
