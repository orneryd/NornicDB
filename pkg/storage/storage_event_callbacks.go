package storage

import "strings"

// storageEventCallback retains the notifier's concrete callback types. The
// delivery shape is selected once at registration, never per published event.
type storageEventCallback interface {
	NodeEventCallback | EdgeEventCallback | NodeDeleteCallback | EdgeDeleteCallback | NamespaceResetCallback
}

// registerStorageEvent forwards an individual callback to the inner notifier,
// preserving both the concrete method delegation and its admission error.
func registerStorageEvent[Callback storageEventCallback](engine Engine, callback Callback, views []*NamespacedEngine, register func(StorageEventNotifier, Callback) error) error {
	notifier, ok := engine.(StorageEventNotifier)
	if !ok {
		return ErrEventSubscriptionUnsupported
	}
	return register(notifier, scopeStorageEvent(callback, views))
}

// firstStorageEventView owns entity-ID scope selection for every payload type.
func firstStorageEventView(views []*NamespacedEngine, id string) *NamespacedEngine {
	for _, view := range views {
		if strings.HasPrefix(id, view.scope) {
			return view
		}
	}
	return nil
}

// scopeStorageEvent selects a concrete delivery closure once, preserving typed
// payloads on the hot path. Scoped events use their first matching view; no
// payload type tests or interface conversions occur during delivery.
func scopeStorageEvent[Callback storageEventCallback](callback Callback, views []*NamespacedEngine) Callback {
	if len(views) == 0 {
		return callback
	}
	switch handler := any(callback).(type) {
	case NodeEventCallback:
		return any(NodeEventCallback(func(node *Node) {
			if node == nil {
				return
			}
			if view := firstStorageEventView(views, string(node.ID)); view != nil {
				handler(view.toUserNode(node, nodeUserView{}))
			}
		})).(Callback)
	case EdgeEventCallback:
		return any(EdgeEventCallback(func(edge *Edge) {
			if edge == nil {
				return
			}
			if view := firstStorageEventView(views, string(edge.ID)); view != nil {
				handler(view.toUserEdge(edge, nil))
			}
		})).(Callback)
	case NodeDeleteCallback:
		return any(NodeDeleteCallback(func(id NodeID) {
			if view := firstStorageEventView(views, string(id)); view != nil {
				handler(NodeID(strings.TrimPrefix(string(id), view.scope)))
			}
		})).(Callback)
	case EdgeDeleteCallback:
		return any(EdgeDeleteCallback(func(id EdgeID) {
			if view := firstStorageEventView(views, string(id)); view != nil {
				handler(EdgeID(strings.TrimPrefix(string(id), view.scope)))
			}
		})).(Callback)
	case NamespaceResetCallback:
		return any(NamespaceResetCallback(func(prefix string) {
			for _, view := range views {
				switch {
				case strings.HasPrefix(view.scope, prefix):
					handler("")
					return
				case strings.HasPrefix(prefix, view.scope):
					handler(strings.TrimPrefix(prefix, view.scope))
					return
				}
			}
		})).(Callback)
	}
	panic("storage: unsupported callback type") // exhaustive constrained union above
}
