package storage

import (
	"errors"
	"strings"
)

// ErrEventSubscriptionUnsupported reports an engine that cannot deliver the
// storage events: neither it nor the engines it wraps publish them.
var ErrEventSubscriptionUnsupported = errors.New("storage: engine does not deliver storage events")

// EventHandlers are the consumers of one subscription. A nil handler is not
// registered.
type EventHandlers struct {
	// NodeWritten and EdgeWritten receive identity-only notices for both creation
	// and update. The publisher constructs no entity image for these handlers.
	NodeWritten    func(NodeWriteNotice)
	EdgeWritten    func(EdgeID)
	NodeCreated    NodeEventCallback
	NodeUpdated    NodeEventCallback
	NodeDeleted    NodeDeleteCallback
	EdgeCreated    EdgeEventCallback
	EdgeUpdated    EdgeEventCallback
	EdgeDeleted    EdgeDeleteCallback
	NamespaceReset NamespaceResetCallback
	// NodeProjection selects the fields needed for ordinary create and update
	// events. Bound embedding outcomes carry the full accepted node.
	NodeProjection NodeEventProjection
	// NodeBodyDemand optionally reports delivery-time interest in an ordinary
	// body projection (update is false for creation). If every body subscriber
	// reports no interest, the publisher skips the body and its callbacks.
	// A nil predicate always requests delivery. When a body is built, all
	// body callbacks may receive it and apply their own current filters.
	NodeBodyDemand func(update bool) bool
}

// NodeWriteNotice identifies an ordinary write or an accepted embedding outcome.
type NodeWriteNotice struct {
	ID               NodeID
	EmbeddingOutcome bool
	// writer is the embedding's writer when it waits for the delivery.
	writer *EmbeddingAttempt
}

// AfterDelivery takes work a handler need not finish before the next notice is
// delivered; call it from the handler. The writer of an embedding outcome does
// the work after the delivery and before its write returns. Where no writer
// waits for the notice, the work is done now. For example:
//
//	NodeWritten: func(notice storage.NodeWriteNotice) {
//		finish := publish(notice.ID)
//		notice.AfterDelivery(finish)
//	}
func (notice NodeWriteNotice) AfterDelivery(work func()) {
	if notice.writer == nil {
		work()
		return
	}
	notice.writer.after = append(notice.writer.after, work)
}

// NodeEventProjection describes the node payload a subscriber needs.
type NodeEventProjection uint8

const (
	NodeEventFull NodeEventProjection = iota
	NodeEventIdentity
	// NodeEventBody delivers the body and embedding dimensions without vector values.
	NodeEventBody
)

// EventSubscriber delivers every storage event, entity changes and namespace
// resets alike, to one set of handlers. The engine that publishes implements
// it; every wrapper forwards it to the engine it wraps (compile-time checked
// in wrapper_capabilities.go and in the wrapper's own package), so a
// subscription reaches the publisher through any configuration of wrappers.
type EventSubscriber interface {
	SubscribeEvents(handlers EventHandlers) error
}

// EventNotificationsSettledReporter is an EventSubscriber that also reports
// when its events are a complete baseline. Subscribing is part of the contract:
// an engine that cannot deliver the events has no baseline to certify. Every
// storage wrapper forwards the report to the publisher it subscribes to, so a
// caller holding any layer of the stack gets the publisher's answer.
type EventNotificationsSettledReporter interface {
	EventSubscriber
	EventNotificationsSettled() bool
}

// EventNotificationsSettled reports whether every previously visible mutation
// has finished delivering its events. An engine that cannot report it returns
// false. Consumers may establish a new revision/event baseline only at such a
// point, and must sample the graph revision again after sampling their event
// counter. It never waits for callbacks, which may themselves be waiting on the
// reader.
func EventNotificationsSettled(engine Engine) bool {
	reporter, ok := engine.(EventNotificationsSettledReporter)
	return ok && reporter.EventNotificationsSettled()
}

// EventNotificationsSettled observes the canonical notification queue. Native
// synchronous commits reserve their queue entry before publishing graph data.
// Buffered commits acknowledge data before their per-operation events exist, and
// one acknowledgement can stand for several events; those cannot certify this
// baseline and conservatively return false.
func (b *BadgerEngine) EventNotificationsSettled() bool {
	if b.writeBehindEnabled() {
		return false
	}
	b.notificationMu.Lock()
	defer b.notificationMu.Unlock()
	return b.notificationHead == nil && !b.notificationDraining
}

// ReadPublicationSettled reports the absence of an in-flight native logical
// publication through a proven committed view. A ready notification has already
// published its data and graph token; delivery to listeners may still be running
// or blocked. Buffered ACKs reserve their hold before publishing the overlay and
// release it after advancing the graph token.
// This does not certify journal coverage: buffered event delivery still cannot
// satisfy EventNotificationsSettled, because ACK/event counts are different.
func ReadPublicationSettled(engine Engine) bool {
	view, proven := resolveEventView(engine)
	return proven && view.publisher.readPublicationSettled()
}

func (b *BadgerEngine) readPublicationSettled() bool {
	b.notificationMu.Lock()
	defer b.notificationMu.Unlock()
	return b.notificationUnready == 0
}

// EventNotificationsSettled forwards the existing publisher's metadata.
func (n *NamespacedEngine) EventNotificationsSettled() bool {
	return EventNotificationsSettled(n.inner)
}

// EventNotificationsSettled forwards the existing publisher's metadata.
func (w *WALEngine) EventNotificationsSettled() bool {
	return EventNotificationsSettled(w.engine)
}

// EventNotificationsSettled forwards the existing publisher's metadata.
func (t *TracedEngine) EventNotificationsSettled() bool {
	return EventNotificationsSettled(t.Engine)
}

// Compile-time contract: a wrapper that forwards the subscription also forwards
// the baseline report. MemoryEngine satisfies both through its embedded publisher.
var (
	_ EventNotificationsSettledReporter = (*BadgerEngine)(nil)
	_ EventNotificationsSettledReporter = (*MemoryEngine)(nil)
	_ EventNotificationsSettledReporter = (*NamespacedEngine)(nil)
	_ EventNotificationsSettledReporter = (*WALEngine)(nil)
	_ EventNotificationsSettledReporter = (*TracedEngine)(nil)
)

// SubscribeEvents subscribes handlers to engine, or reports that it cannot
// deliver events. It checks engine only, never unwrapping it: a wrapper that
// does not forward the capability is an error, not a silent gap.
func SubscribeEvents(engine Engine, handlers EventHandlers) error {
	subscriber, ok := engine.(EventSubscriber)
	if !ok || subscriber == nil {
		return ErrEventSubscriptionUnsupported
	}
	return subscriber.SubscribeEvents(handlers)
}

// SubscribeEvents registers handlers with the commit-ordered callbacks.
func (b *BadgerEngine) SubscribeEvents(handlers EventHandlers) error {
	if handlers.NodeWritten != nil {
		b.registerNodeHandler(nodeEventHandler{notice: handlers.NodeWritten}, false)
		b.registerNodeHandler(nodeEventHandler{notice: handlers.NodeWritten}, true)
	}
	if handlers.EdgeWritten != nil {
		b.registerEdgeHandler(edgeEventHandler{notice: handlers.EdgeWritten}, false)
		b.registerEdgeHandler(edgeEventHandler{notice: handlers.EdgeWritten}, true)
	}
	b.registerNodeEvent(handlers.NodeCreated, false, handlers.NodeProjection, handlers.NodeBodyDemand)
	b.registerNodeEvent(handlers.NodeUpdated, true, handlers.NodeProjection, handlers.NodeBodyDemand)
	b.OnNodeDeleted(handlers.NodeDeleted)
	b.OnEdgeCreated(handlers.EdgeCreated)
	b.OnEdgeUpdated(handlers.EdgeUpdated)
	b.OnEdgeDeleted(handlers.EdgeDeleted)
	b.OnNamespaceReset(handlers.NamespaceReset)
	return nil
}

// SubscribeEvents forwards to the inner engine; WAL does not translate IDs.
func (w *WALEngine) SubscribeEvents(handlers EventHandlers) error {
	return SubscribeEvents(w.engine, handlers)
}

// SubscribeEvents forwards to the traced engine.
func (t *TracedEngine) SubscribeEvents(handlers EventHandlers) error {
	return SubscribeEvents(t.Engine, handlers)
}

// SubscribeEvents forwards this namespace's events with namespace-stripped
// IDs. A reset covering the whole namespace is reported with an empty prefix;
// one inside it, with the prefix stripped; one elsewhere, not at all.
func (n *NamespacedEngine) SubscribeEvents(handlers EventHandlers) error {
	return SubscribeEvents(n.inner, scopeEventHandlers(handlers, []*NamespacedEngine{n}))
}

// SubscribeEvents resolves every readable participant before registration and
// reports an unavailable one instead of silently omitting its events. Shared
// underlying engines are registered once with all of their namespace views.
func (c *CompositeEngine) SubscribeEvents(handlers EventHandlers) error {
	targets, err := c.eventTargets()
	if err != nil {
		return err
	}
	for _, target := range targets {
		if _, ok := target.engine.(EventSubscriber); !ok {
			return ErrEventSubscriptionUnsupported
		}
	}
	for _, target := range targets {
		if err := SubscribeEvents(target.engine, scopeEventHandlers(handlers, target.views)); err != nil {
			return err
		}
	}
	return nil
}

// scopeEventHandlers keeps the same projection for a namespaced wrapper and
// every namespaced view of a shared composite publisher.
func scopeEventHandlers(handlers EventHandlers, views []*NamespacedEngine) EventHandlers {
	translated := EventHandlers{NodeProjection: handlers.NodeProjection, NodeBodyDemand: handlers.NodeBodyDemand}
	if handler := handlers.NodeWritten; handler != nil {
		translated.NodeWritten = func(notice NodeWriteNotice) {
			if view := firstStorageEventView(views, string(notice.ID)); view != nil {
				notice.ID = NodeID(strings.TrimPrefix(string(notice.ID), view.scope))
				handler(notice)
			}
		}
	}
	if handler := handlers.EdgeWritten; handler != nil {
		translated.EdgeWritten = scopeStorageEvent(EdgeDeleteCallback(handler), views)
	}
	if handler := handlers.NodeCreated; handler != nil {
		translated.NodeCreated = scopeStorageEvent(handler, views)
	}
	if handler := handlers.NodeUpdated; handler != nil {
		translated.NodeUpdated = scopeStorageEvent(handler, views)
	}
	if handler := handlers.NodeDeleted; handler != nil {
		translated.NodeDeleted = scopeStorageEvent(handler, views)
	}
	if handler := handlers.EdgeCreated; handler != nil {
		translated.EdgeCreated = scopeStorageEvent(handler, views)
	}
	if handler := handlers.EdgeUpdated; handler != nil {
		translated.EdgeUpdated = scopeStorageEvent(handler, views)
	}
	if handler := handlers.EdgeDeleted; handler != nil {
		translated.EdgeDeleted = scopeStorageEvent(handler, views)
	}
	if handler := handlers.NamespaceReset; handler != nil {
		translated.NamespaceReset = scopeStorageEvent(handler, views)
	}

	return translated
}
