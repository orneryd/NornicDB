package storage

// IsCurrentReadOrigin reports whether this node image was delivered from the
// transaction's canonical last-committed read at read time. It is query-only
// provenance and is never persisted.
func (node *Node) IsCurrentReadOrigin() bool {
	return node != nil && node.runtime != nil && node.runtime.currentReadOrigin
}

// IsCurrentReadOrigin reports whether this relationship image was delivered
// from the transaction's canonical last-committed read at read time. It is
// query-only provenance and is never persisted.
func (edge *Edge) IsCurrentReadOrigin() bool {
	return edge != nil && edge.currentReadOrigin
}

// setCurrentReadOrigin sets or clears this image's query-only read origin.
func (node *Node) setCurrentReadOrigin(current bool) {
	if node == nil {
		return
	}
	state := node.runtimeState()
	if state.currentReadOrigin == current {
		return
	}
	state.currentReadOrigin = current
	if !current {
		state.writeOwnedReadOrigin = false
	}
	node.setRuntimeState(state)
}

func (edge *Edge) setCurrentReadOrigin(current bool) {
	if edge != nil {
		edge.currentReadOrigin = current
		if !current {
			edge.writeOwnedReadOrigin = false
		}
	}
}

func markCurrentReadNode(node *Node) *Node {
	node.setCurrentReadOrigin(true)
	return node
}

func markCurrentReadEdge(edge *Edge) *Edge {
	edge.setCurrentReadOrigin(true)
	return edge
}

// markCurrentReadValue sets the query-only current origin when value carries a
// native node or relationship image.
func markCurrentReadValue(value any) {
	switch entity := value.(type) {
	case *Node:
		entity.setCurrentReadOrigin(true)
	case *Edge:
		entity.setCurrentReadOrigin(true)
	}
}

func markCurrentReadImages[ID ~string, T any](images map[ID]T) map[ID]T {
	for _, image := range images {
		markCurrentReadValue(image)
	}
	return images
}

// IsWriteOwnedReadOrigin reports whether this exact delivered image was read
// under its own entity write authority. Reading through a locked adjacent node
// provides a current view, but does not protect this entity's property values.
func (node *Node) IsWriteOwnedReadOrigin() bool {
	return node != nil && node.runtime != nil && node.runtime.writeOwnedReadOrigin
}

// IsWriteOwnedReadOrigin reports the same protection for a relationship image.
func (edge *Edge) IsWriteOwnedReadOrigin() bool {
	return edge != nil && edge.writeOwnedReadOrigin
}

func markWriteOwnedReadValue(value any) {
	switch entity := value.(type) {
	case *Node:
		if entity == nil {
			return
		}
		state := entity.runtimeState()
		state.currentReadOrigin, state.writeOwnedReadOrigin = true, true
		entity.setRuntimeState(state)
	case *Edge:
		if entity != nil {
			entity.currentReadOrigin, entity.writeOwnedReadOrigin = true, true
		}
	}
}

// markWriteOwnedReadOriginLocked stamps only a newly delivered image, never a
// previously returned alias. Its lock/pending membership is checked while the
// native operation owns tx.mu; no engine reference or entity body is retained.
func (tx *BadgerTransaction) markWriteOwnedReadOriginLocked(value any) {
	switch entity := value.(type) {
	case *Node:
		if entity == nil {
			return
		}
		_, pending := tx.pendingNodes[entity.ID]
		if pending || len(tx.entityLocks.held) != 0 && tx.entityLocks.find(entityWriteLockKey(bufferedNodeEntity, string(entity.ID))) != nil {
			markWriteOwnedReadValue(entity)
		}
	case *Edge:
		if entity == nil {
			return
		}
		_, pending := tx.pendingEdges[entity.ID]
		if pending || len(tx.entityLocks.held) != 0 && tx.entityLocks.find(entityWriteLockKey(bufferedEdgeEntity, string(entity.ID))) != nil {
			markWriteOwnedReadValue(entity)
		}
	}
}

// IsPartialImage reports whether a statement that writes was handed this image without
// all properties of the node.
func (node *Node) IsPartialImage() bool {
	return node != nil && node.runtime != nil && node.runtime.partial
}

// IsPartialImage reports the same for a relationship.
func (edge *Edge) IsPartialImage() bool { return edge != nil && edge.partial }

// MarkPartialImage tells that a view took properties out of this image.
func (node *Node) MarkPartialImage() {
	state := node.runtimeState()
	state.partial = true
	node.setRuntimeState(state)
}

// MarkPartialImage does so for a relationship.
func (edge *Edge) MarkPartialImage() { edge.partial = true }

// TakeImage gives node the state of current, another image of the same node. What the
// statement has read of node before still counts, unless the transaction owns the state.
func (node *Node) TakeImage(current *Node) {
	handed := node.handOut()
	*node = *current
	if state := current.runtimeState(); state.handed != nil && state.handed != handed {
		state.handed = handed
		node.setRuntimeState(state)
	}
}

// TakeImage does so for a relationship.
func (edge *Edge) TakeImage(current *Edge) {
	handed := edge.handed
	*edge = *current
	if current.handed != nil {
		edge.handed = handed
	}
}
