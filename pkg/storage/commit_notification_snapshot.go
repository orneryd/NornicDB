package storage

import "slices"

// committedEvent retains only fields consumed by notification delivery.
// Native transaction after-images are private and immutable. Other writers
// detach their input before their caller can mutate it.
type committedEvent struct {
	Type             OperationType
	Node             *Node
	Edge             *Edge
	NodeID           NodeID
	EdgeID           EdgeID
	DeletedEdgeIDs   []EdgeID
	embeddingOutcome bool
}

func captureCommittedEvent(op *Operation, private bool) committedEvent {
	event := committedEvent{Type: op.Type, NodeID: op.NodeID, EdgeID: op.EdgeID, embeddingOutcome: op.embeddingOutcome}
	switch op.Type {
	case OpCreateNode, OpUpdateNode:
		event.Node = op.Node
		if !private && op.Node != nil && !(op.embeddingOutcome && op.Node.EmbeddingAttempt() != nil) {
			event.Node = copyNode(op.Node)
		}
	case OpCreateEdge, OpUpdateEdge:
		event.Edge = op.Edge
		if !private && op.Edge != nil {
			event.Edge = copyEdge(op.Edge)
		}
	case OpDeleteNode:
		event.DeletedEdgeIDs = slices.Clone(op.DeletedEdgeIDs)
	}
	return event
}
