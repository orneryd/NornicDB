package storage

type nodeEventHandler struct {
	callback     NodeEventCallback
	identityOnly bool
}

func (b *BadgerEngine) registerNodeEvent(callback NodeEventCallback, update, identityOnly bool) {
	if callback == nil {
		return
	}
	b.callbackMu.Lock()
	defer b.callbackMu.Unlock()
	handler := nodeEventHandler{callback: callback, identityOnly: identityOnly}
	if update {
		b.onNodeUpdated = append(b.onNodeUpdated, handler)
	} else {
		b.onNodeCreated = append(b.onNodeCreated, handler)
	}
}

// deliverNodeEvent selects subscribers at delivery, including those registered
// after commit. The two payload shapes get separate bodies when both are used.
// Borrowed chunks only reach full-image subscribers through a detached copy.
func (b *BadgerEngine) deliverNodeEvent(node *Node, update, borrowedChunks bool) {
	b.callbackMu.RLock()
	callbacks := b.onNodeCreated
	if update {
		callbacks = b.onNodeUpdated
	}
	b.callbackMu.RUnlock()

	if node == nil || node.EmbeddingAttempt() != nil {
		for _, handler := range callbacks {
			handler.callback(node)
		}
		return
	}
	id := node.ID
	var identity, full *Node
	for _, handler := range callbacks {
		if handler.identityOnly {
			if identity == nil {
				identity = &Node{ID: id}
			}
			handler.callback(identity)
			continue
		}
		if full == nil {
			full = node
			if borrowedChunks && len(node.ChunkEmbeddings) != 0 {
				// Capture already detached all fields except the chunks.
				image := *node
				image.ChunkEmbeddings = copyChunkVectors(node.ChunkEmbeddings)
				full = &image
			}
		}
		handler.callback(full)
	}
}
