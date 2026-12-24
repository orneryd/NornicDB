package storage

import (
	"fmt"
	"sync"
)

// A commit reserves its notification position while publishing, then becomes
// ready after storage locks and the database's quota/accounting lease release.
// A reentrant write enqueues behind its caller instead of waiting for itself.
type commitNotification struct {
	ops []committedEvent
	// Private transaction images can be retained until a subscriber requests a mutable image.
	privateImages bool
	// reset, when set, reports a DeleteByPrefix of this prefix instead of ops.
	reset *string
	// consumed, when set, is closed once the notification was dispatched.
	consumed chan struct{}
	// pooled marks a publication hold, returned to publicationHolds once it
	// was dispatched; its holder no longer refers to it after completing it.
	pooled   bool
	ready    bool
	reserved bool
	next     *commitNotification
}

// A direct event keeps its one-operation backing store with the queue entry.
type singleCommitNotification struct {
	commitNotification
	operation [1]committedEvent
}

func (b *BadgerEngine) hasCommitListeners() bool {
	b.callbackMu.RLock()
	defer b.callbackMu.RUnlock()
	return len(b.onNodeCreated)+len(b.onNodeUpdated)+len(b.onNodeDeleted)+len(b.onEdgeCreated)+len(b.onEdgeUpdated)+len(b.onEdgeDeleted)+len(b.onNamespaceReset) > 0
}

// publishNamespaceReset reports a DeleteByPrefix after it removed everything,
// behind the notifications already reserved, so a consumer drops its state for
// the namespace after the events that preceded the deletion. DeleteByPrefix
// awaits the returned notification (awaitCommitNotification) once its locks
// are released, so a database recreated after it returns never meets the
// dropped one's derived state.
func (b *BadgerEngine) publishNamespaceReset(prefix string) *commitNotification {
	b.resetManagedEntityUsage(prefix)
	n := b.queueCommitOperations(nil, nil, notificationAwaited)
	if n == nil {
		return nil
	}
	n.reset = &prefix
	b.completeCommitNotification(n)
	return n
}

// awaitCommitNotification returns once n was dispatched. A consumer that
// deleted a prefix from its own callback would wait on itself; none does.
func (b *BadgerEngine) awaitCommitNotification(n *commitNotification) {
	if n != nil && n.consumed != nil {
		<-n.consumed
	}
}

// notificationAdmission selects when the canonical notification owner reserves
// its queue position. Physical writes reserve under timestamp assignment.
type notificationAdmission uint8

const (
	notificationImmediate notificationAdmission = iota
	notificationAtCommit
	// notificationAwaited reserves an immediate fence with one completion owner.
	notificationAwaited
)

// queueCommitOperations owns payload creation, queue admission and direct
// completion. At-commit payloads are reserved by the commit writer and become
// ready only after their caller releases storage and accounting locks.
func (b *BadgerEngine) queueCommitOperations(ops []Operation, direct *Operation, admission notificationAdmission) *commitNotification {
	// Immediate notifications describe an already visible mutation. Keep its
	// revision and deletion cleanup in the same canonical operation owner.
	// At-commit writes perform these effects inside ordered publication.
	if admission == notificationImmediate || admission == notificationAwaited {
		if direct != nil {
			b.prepareCommitOperations([]Operation{*direct})
		} else {
			b.prepareCommitOperations(ops)
		}
	}
	var n *commitNotification
	if direct != nil {
		if !b.hasCommitListeners() && !hasEmbeddingOutcome([]Operation{*direct}) {
			return nil
		}
		single := &singleCommitNotification{operation: [1]committedEvent{captureCommittedEvent(direct, false)}}
		n = &single.commitNotification
		n.ops = single.operation[:]
	}
	if n == nil && !b.hasCommitListeners() && !hasEmbeddingOutcome(ops) {
		return nil
	}
	if n == nil {
		n = &commitNotification{}
		if len(ops) > 0 {
			capturePublicationOperations(n, ops)
		}
	}
	if admission == notificationAwaited {
		n.consumed = make(chan struct{})
	}
	if admission == notificationImmediate || admission == notificationAwaited {
		b.reserveCommitNotification(n)
		if direct != nil {
			b.completeCommitNotification(n)
		}
	}
	return n
}

// holdPublication reserves a place in the notification order that delivers
// nothing; the notifications queued behind it are delivered once it is
// completed. A write ordered after the write-behind buffer holds one from its
// write barrier until it released every lock it took, and a replay holds one
// while it publishes the commits it applied, so no listener runs on a
// goroutine that holds a write-order stripe or the commit gate, or that such
// a goroutine waits for. Without write-behind there is nothing to hold.
func (b *BadgerEngine) holdPublication() *commitNotification {
	if b.writeBehind == nil {
		return nil
	}
	n := publicationHolds.Get().(*commitNotification)
	n.pooled = true
	return b.queueCommitNotification(n)
}

var publicationHolds = sync.Pool{New: func() any { return new(commitNotification) }}

func (b *BadgerEngine) queueCommitNotification(n *commitNotification) *commitNotification {
	b.reserveCommitNotification(n)
	return n
}

// errNotificationAfterSeal reports a commit notification reserved after the
// engine sealed admission; its listeners are not run against retiring state.
var errNotificationAfterSeal = fmt.Errorf("commit notification reserved after engine close sealed admission: %w", ErrStorageClosed)

func (b *BadgerEngine) reserveCommitNotification(n *commitNotification) {
	if n == nil {
		return
	}
	b.notificationMu.Lock()
	if n.reserved {
		b.notificationMu.Unlock()
		return
	}
	// Every reserver is admitted engine work: a durable write holds the
	// barrier Close takes before sealing, and the other producers are
	// stopped before the seal. A refusal is therefore a broken invariant,
	// reported through Close's outcome rather than delivered after retirement.
	if !b.work.Enter() {
		b.notificationMu.Unlock()
		b.work.RecordError("", errNotificationAfterSeal)
		if n.consumed != nil {
			close(n.consumed)
		}
		return
	}
	// The reservation holds its engine admission until delivery, so
	// retirement never releases the state a listener runs against.
	n.reserved = true
	b.notificationUnready++
	if b.notificationTail == nil {
		b.notificationHead = n
	} else {
		b.notificationTail.next = n
	}
	b.notificationTail = n
	b.notificationMu.Unlock()
}

func hasEmbeddingOutcome(ops []Operation) bool {
	for _, op := range ops {
		if op.embeddingOutcome {
			return true
		}
	}
	return false
}

func (b *BadgerEngine) prepareCommitOperations(ops []Operation, revisions ...bool) {
	publishRevision := len(revisions) == 0 || revisions[0]
	for i := range ops {
		op := &ops[i]
		switch op.Type {
		case OpCreateNode, OpUpdateNode:
			if publishRevision {
				b.graphMutationVersions.changed(namespaceForNodeID(op.Node.ID))
			}
		case OpDeleteNode:
			if publishRevision {
				b.graphMutationVersions.changed(namespaceForNodeID(op.NodeID))
			}
			b.forgetManualSuppression(manualSuppressionNode, string(op.NodeID))
			b.deleteCleanup.recordDelete()
			for _, id := range op.DeletedEdgeIDs {
				if publishRevision {
					b.graphMutationVersions.changed(namespaceForEdgeID(id))
				}
				b.forgetManualSuppression(manualSuppressionEdge, string(id))
				b.deleteCleanup.recordDelete()
			}
		case OpCreateEdge, OpUpdateEdge:
			if publishRevision {
				b.graphMutationVersions.changed(namespaceForEdgeID(op.Edge.ID))
			}
		case OpDeleteEdge:
			if publishRevision {
				b.graphMutationVersions.changed(namespaceForEdgeID(op.EdgeID))
			}
			b.forgetManualSuppression(manualSuppressionEdge, string(op.EdgeID))
			b.deleteCleanup.recordDelete()
		}
	}
}

func (b *BadgerEngine) completeCommitNotification(n *commitNotification) {
	if b.readyCommitNotification(n) {
		b.deliverCommitNotifications(n)
	}
}

func (b *BadgerEngine) readyCommitNotification(n *commitNotification) bool {
	if n == nil {
		return false
	}
	b.notificationMu.Lock()
	if !n.reserved {
		b.notificationMu.Unlock()
		return false
	}
	if !n.ready {
		n.ready = true
		b.notificationUnready--
	}
	b.notificationMu.Unlock()
	return true
}

// waitingWriter is the writer of an embedding outcome that waits for its
// delivery, or nil. Read it once the notification is ready.
func (n *commitNotification) waitingWriter() *EmbeddingAttempt {
	for i := range n.ops {
		if op := &n.ops[i]; op.embeddingOutcome && op.Node != nil {
			if attempt := op.Node.EmbeddingAttempt(); attempt.writerWaits() {
				return attempt
			}
		}
	}
	return nil
}

// drainCommitNotifications delivers the ready notifications at the head of
// the order, unless another goroutine is delivering them already.
func (b *BadgerEngine) drainCommitNotifications() { b.deliverCommitNotifications(nil) }

// deliverCommitNotifications is drainCommitNotifications for the goroutine
// that completed own. Publishing an embedding takes as long as its text has
// chunks, so nobody does it for its writer: at the outcome of a writer that
// waits, any other goroutine stops and gives that writer the turn. The writer
// goes on from there, so every notification is still delivered in order.
func (b *BadgerEngine) deliverCommitNotifications(own *commitNotification) {
	b.notificationMu.Lock()
	if b.notificationDraining {
		b.notificationMu.Unlock()
		return
	}
	b.notificationDraining = true
	var firstPanic any
	for {
		n := b.notificationHead
		var writer *EmbeddingAttempt
		if n != nil && n.ready && n != own {
			writer = n.waitingWriter()
		}
		if n == nil || !n.ready || writer != nil {
			b.notificationDraining = false
			b.notificationMu.Unlock()
			if writer != nil {
				select {
				case writer.turn <- func() { b.deliverCommitNotifications(n) }:
				default: // It has the turn already.
				}
			}
			if firstPanic != nil {
				panic(firstPanic)
			}
			return
		}
		b.notificationHead = n.next
		if b.notificationHead == nil {
			b.notificationTail = nil
		}
		b.notificationMu.Unlock()
		func() {
			defer b.work.Leave()
			if n.consumed != nil {
				defer close(n.consumed)
			}
			defer func() {
				if p := recover(); p != nil && firstPanic == nil {
					firstPanic = p
				}
			}()
			deliveringToListeners()
			if n.reset != nil {
				b.dispatchNamespaceReset(*n.reset)
			} else {
				for _, op := range n.ops {
					switch op.Type {
					case OpCreateNode:
						b.deliverNodeEvent(op.Node, false, n.privateImages)
					case OpUpdateNode:
						b.dispatchNodeUpdatedOutcome(op.Node, op.embeddingOutcome, n.privateImages)
					case OpDeleteNode:
						for _, id := range op.DeletedEdgeIDs {
							b.dispatchEdgeDeleted(id)
						}
						b.dispatchNodeDeleted(op.NodeID)
					case OpCreateEdge:
						b.deliverEdgeEvent(op.Edge, false, n.privateImages)
					case OpUpdateEdge:
						b.deliverEdgeEvent(op.Edge, true, n.privateImages)
					case OpDeleteEdge:
						b.dispatchEdgeDeleted(op.EdgeID)
					}
				}
			}
		}()
		if n.pooled {
			*n = commitNotification{}
			publicationHolds.Put(n)
		}
		b.notificationMu.Lock()
	}
}
