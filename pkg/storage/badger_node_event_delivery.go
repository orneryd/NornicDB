package storage

type nodeEventHandler struct {
	callback   NodeEventCallback
	projection NodeEventProjection
}

func (b *BadgerEngine) registerNodeEvent(callback NodeEventCallback, update bool, projection NodeEventProjection) {
	if callback == nil {
		return
	}
	b.callbackMu.Lock()
	defer b.callbackMu.Unlock()
	handler := nodeEventHandler{callback: callback, projection: projection}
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
	var needBody, needFull bool
	for _, handler := range callbacks {
		switch handler.projection {
		case NodeEventIdentity:
		case NodeEventBody:
			needBody = true
		default:
			needFull = true
		}
	}
	var identity, body, full *Node
	if needBody {
		// Build the body before any full callback can mutate its payload.
		if needFull {
			body = copyNodeWithoutEmbeddings(node)
		} else {
			image := *node
			image.ChunkEmbeddings, image.NamedEmbeddings = nil, nil
			body = &image
		}
		state := body.runtimeState()
		state.eventEmbeddingDimensions = node.EventEmbeddingDimensions()
		body.setRuntimeState(state)
	}
	for _, handler := range callbacks {
		switch handler.projection {
		case NodeEventIdentity:
			if identity == nil {
				identity = &Node{ID: id}
			}
			handler.callback(identity)
			continue
		case NodeEventBody:
			handler.callback(body)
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
