package storage

type nodeEventHandler struct {
	notice     func(NodeWriteNotice)
	callback   NodeEventCallback
	projection NodeEventProjection
	bodyDemand func(bool) bool
}

func (b *BadgerEngine) registerNodeEvent(callback NodeEventCallback, update bool, projection NodeEventProjection, demand func(bool) bool) {
	if callback == nil {
		return
	}
	b.registerNodeHandler(nodeEventHandler{callback: callback, projection: projection, bodyDemand: demand}, update)
}

func (b *BadgerEngine) registerNodeHandler(handler nodeEventHandler, update bool) {
	b.callbackMu.Lock()
	defer b.callbackMu.Unlock()
	if update {
		b.onNodeUpdated = append(b.onNodeUpdated, handler)
	} else {
		b.onNodeCreated = append(b.onNodeCreated, handler)
	}
}

// deliverNodeEvent selects subscribers at delivery, including those registered
// after commit. The two payload shapes get separate bodies when both are used.
// Transaction-owned images stay private. Only subscribers requesting a body
// or full image materialize that shape.
func (b *BadgerEngine) deliverNodeEvent(node *Node, update, private bool) {
	b.callbackMu.RLock()
	callbacks := b.onNodeCreated
	if update {
		callbacks = b.onNodeUpdated
	}
	b.callbackMu.RUnlock()

	if node == nil || node.EmbeddingAttempt() != nil {
		// Listeners (including the search index) must observe the accepted
		// image before the worker callback. They may replace the provider.
		// Yield its lease before reentry and recheck generation on delivery.
		if node != nil && len(callbacks) != 0 {
			if attempt := node.EmbeddingAttempt(); attempt.handoff.Swap(false) {
				attempt.provider.Unlock()
			}
		}
		var notice NodeWriteNotice
		if node != nil {
			notice = NodeWriteNotice{ID: node.ID, EmbeddingOutcome: true}
			if attempt := node.EmbeddingAttempt(); attempt.writerWaits() {
				notice.writer = attempt
			}
		}
		for _, handler := range callbacks {
			if handler.notice != nil {
				if node != nil {
					handler.notice(notice)
				}
			} else {
				if private && node != nil {
					node = copyNode(node)
					private = false
				}
				handler.callback(node)
			}
		}
		return
	}
	id := node.ID
	var needBody, needFull bool
	for _, handler := range callbacks {
		if handler.notice != nil {
			continue
		}
		switch handler.projection {
		case NodeEventIdentity:
		case NodeEventBody:
			needBody = needBody || handler.bodyDemand == nil || handler.bodyDemand(update)
		default:
			needFull = true
		}
	}
	var identity, body, full *Node
	if needBody {
		// Build the body before any full callback can mutate its payload.
		if needFull || private {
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
		if handler.notice != nil {
			handler.notice(NodeWriteNotice{ID: id})
			continue
		}
		switch handler.projection {
		case NodeEventIdentity:
			if identity == nil {
				identity = &Node{ID: id}
			}
			handler.callback(identity)
			continue
		case NodeEventBody:
			if body != nil {
				handler.callback(body)
			}
			continue
		}
		if full == nil {
			full = node
			if private {
				full = copyNode(node)
			}
		}
		handler.callback(full)
	}
}

type edgeEventHandler struct {
	image  EdgeEventCallback
	notice func(EdgeID)
}

func (b *BadgerEngine) registerEdgeHandler(handler edgeEventHandler, update bool) {
	b.callbackMu.Lock()
	defer b.callbackMu.Unlock()
	if update {
		b.onEdgeUpdated = append(b.onEdgeUpdated, handler)
	} else {
		b.onEdgeCreated = append(b.onEdgeCreated, handler)
	}
}
func (b *BadgerEngine) deliverEdgeEvent(edge *Edge, update, private bool) {
	b.callbackMu.RLock()
	callbacks := b.onEdgeCreated
	if update {
		callbacks = b.onEdgeUpdated
	}
	b.callbackMu.RUnlock()
	var id EdgeID
	if edge != nil {
		id = edge.ID
	}
	for _, h := range callbacks {
		if h.notice != nil {
			if edge != nil {
				h.notice(id)
			}
		} else {
			if private {
				edge = copyEdge(edge)
				private = false
			}
			h.image(edge)
		}
	}
}
