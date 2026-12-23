package storage

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
)

// EntityCommitSubmitter is discovered before unwrapping a storage wrapper.
// A non-nil error means definitely not accepted; accepted callers receive a
// receipt whose terminal owner survives waiter cancellation.
type EntityCommitSubmitter interface {
	SubmitEntityCommit(context.Context, *PreparedEntityCommit, func(CommitOutcome)) (*CommitReceipt, error)
}

// PreparedEntityCommit transfers one validated native transaction to an
// accepted command. It retains native snapshot/admission ownership until the
// command chooses physical commit or definite discard. Caller wait cancellation
// is not a discard decision.
type PreparedEntityCommit struct {
	// Author: NOR-288 lane (Codex), 2026-10-26. The retained authority owner
	// is reused by applications of this same accepted logical command.
	accepted             atomic.Bool
	mode                 EntityCommitMode
	application          acceptedEntityApplication
	authorityOwner       string
	markRecoveryPending  func()
	hooksMu              sync.Mutex
	appliedHooks         []func()
	retainAuthority      func(context.Context) (func(), error)
	engine               *BadgerEngine
	terminal             CommitOutcome
	afterPublication     func()
	namespace, logicalID string
	operations           []Operation
	changes              []StoredEntityChange
	countsOnly           bool
	decide               chan bool
	finished             chan error
	once                 sync.Once
	// parked is the transaction while it waits at its prepared hand-off, for
	// the journal's question before a record of more than one frame. It is nil
	// for an accepted application, which is not measured: storeValueLimitError
	// returns nil without it.
	parked *BadgerTransaction
	// walMutationAdmission is the journal mutation admission preparation took
	// before the store's write barrier. Submission transfers this same share
	// to acceptance; the parked transaction's close releases it on abort.
	walMutationAdmission *nativeWALAdmission
	// capture is the change-capture decision of the commit this frame
	// prepares; a retry of its application carries it (NOR-412).
	capture changeCaptureDecision
}

func (p *PreparedEntityCommit) Namespace() string { return p.namespace }

// storeValueLimitError decides the store's value limit on the parked
// transaction's staged state (storeValueLimitErrorLocked). The journal asks
// it before it writes a record of more than one frame, while the transaction
// waits at its hand-off with its lock released.
func (p *PreparedEntityCommit) storeValueLimitError(ctx context.Context) error {
	tx := p.parked
	if tx == nil {
		return nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.storeValueLimitErrorLocked(ctx)
}
func (p *PreparedEntityCommit) LogicalID() string { return p.logicalID }

// Operations returns detached diagnostic images, including before-images and
// cascading-deletion IDs. Encoders use EntityTransactionRequest{Prepared: p}
// to read the immutable accepted snapshot without allocating this public copy.
func (p *PreparedEntityCommit) Operations() []Operation {
	ops := append([]Operation(nil), p.operations...)
	for i := range ops {
		op := &ops[i]
		op.Node = copyNode(op.Node)
		op.Edge = copyEdge(op.Edge)
		op.OldNode = copyNode(op.OldNode)
		op.OldEdge = copyEdge(op.OldEdge)
		op.DeletedEdgeIDs = slices.Clone(op.DeletedEdgeIDs)
		op.DeletedEdgeFacts = slices.Clone(op.DeletedEdgeFacts)
	}
	return ops
}

// CountDelta projects namespace-scoped physical counts without copying images.
// The prepared pairs remain private and immutable throughout admission.
func (p *PreparedEntityCommit) CountDelta() (nodes, edges int64) {
	return StoredEntityCountDelta(p.namespace, p.changes)
}
func (p *PreparedEntityCommit) changesForObserver(countsOnly bool) []StoredEntityChange {
	if p.countsOnly && !countsOnly {
		return p.Changes()
	}
	return p.changes
}

func (p *PreparedEntityCommit) Changes() []StoredEntityChange {
	changes := append([]StoredEntityChange(nil), p.changes...)
	for i := range changes {
		v := &changes[i]
		v.BeforeNode = CopyNode(v.BeforeNode)
		v.AfterNode = CopyNode(v.AfterNode)
		v.BeforeEdge = CopyEdge(v.BeforeEdge)
		v.AfterEdge = CopyEdge(v.AfterEdge)
	}
	return changes
}
func (p *PreparedEntityCommit) startCommit(afterPublication func()) error {
	// The command owner chooses this native completion. Submission arbitrates
	// its own context before this handoff; the preparation waiter's cancellation
	// cannot discard a command that an outer owner has already accepted.
	selected := false
	p.once.Do(func() {
		selected = true
		p.afterPublication = func() {
			drainReleaseCallbacks(&p.hooksMu, &p.appliedHooks)
			if afterPublication != nil {
				afterPublication()
			}
		}

		p.decide <- true
	})
	if !selected {
		return ErrTransactionClosed
	}
	return nil
}
func (p *PreparedEntityCommit) Commit(afterPublication func()) error {
	if err := p.startCommit(afterPublication); err != nil {
		return err
	}
	return <-p.finished
}

func (p *PreparedEntityCommit) Abort() { p.once.Do(func() { p.decide <- false; <-p.finished }) }

var errPreparedEntityDiscarded = errors.New("prepared entity commit discarded")

// EntityCommitRequest identifies an accepted commit and optional decoded changes.
// Operations are staged only when LogicalID has not already been acknowledged.
// An already-staged transaction leaves Operations nil; replay passes its existing
// operation slice without copying it or allocating a staging callback.
type EntityCommitRequest struct {
	LogicalID  string
	Operations []Operation
	// VectorReferences is copied from a decoded envelope; zero stages complete images.
	VectorReferences ManagedVectorReferences
}

// PrepareEntityCommit prepares a managed write using its submission route.
// The transaction may have been opened directly on the native store, below
// the journal that must admit this write before it takes the store barrier.
func (r EntityCommitRoute) PrepareEntityCommit(ctx context.Context, tx *BadgerTransaction, request EntityCommitRequest) (*PreparedEntityCommit, error) {
	owner, _ := r.Submitter.(*WALEngine)
	return tx.prepareEntityCommit(ctx, request, owner)
}

// PrepareEntityCommit observes the logical receipt once, stages new entity work,
// and runs the native commit pipeline up to its prephysical boundary. A staging
// error leaves cleanup with the caller. Schema transactions use ordinary Commit.
// ctx retains the caller lifetime until publication acceptance.
func (tx *BadgerTransaction) PrepareEntityCommit(ctx context.Context, request EntityCommitRequest) (*PreparedEntityCommit, error) {
	return tx.prepareEntityCommit(ctx, request, nil)
}

func (tx *BadgerTransaction) prepareEntityCommit(ctx context.Context, request EntityCommitRequest, walOwner *WALEngine) (*PreparedEntityCommit, error) {
	logicalID := request.LogicalID
	if logicalID == "" {
		return nil, ErrInvalidID
	}
	var walAdmission *nativeWALAdmission
	applied, receiptErr := func() (bool, error) {
		if err := tx.mu.LockContext(ctx); err != nil {
			return false, err
		}
		defer tx.mu.Unlock()
		if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
			return false, err
		}
		if tx.namespace == "" || logicalID == "" {
			return false, ErrInvalidData
		}
		// The engine owns receipt observation: it reads through this
		// transaction first, keeping the marker in this transaction's conflict
		// set, then the buffer generations and the physical marker under its
		// retirement exclusion. An absent receipt is staged under the key the
		// observation already built.
		observation, err := tx.engine.observeBufferedCommitReceipt(ctx, bufferedReceiptRead{
			namespace: tx.namespace,
			logicalID: logicalID,
			native:    tx.badgerTx,
		})
		if err != nil {
			return false, err
		}
		if observation.present {
			return true, nil
		}
		tx.bufferSet(observation.key, []byte{1})
		if walOwner == nil {
			walOwner = tx.walCommitOwner
		}
		walAdmission = tx.walMutationAdmission
		return false, nil
	}()
	if receiptErr != nil {
		return nil, receiptErr
	}
	if applied {
		if err := tx.mu.LockContext(ctx); err != nil {
			return nil, err
		}
		namespace := tx.namespace
		engine := tx.engine
		mode := tx.commitMode
		tx.mu.Unlock()
		_ = tx.Rollback()
		tx.clientDetached.Store(true)
		done := make(chan error, 1)
		done <- nil
		return &PreparedEntityCommit{engine: engine, mode: mode, namespace: namespace, logicalID: logicalID, decide: make(chan bool, 1), finished: done, terminal: CommitOutcome{State: CommitApplied}}, nil
	}
	operations, err := request.VectorReferences.resolve(ctx, tx, request.Operations)
	if err != nil {
		return nil, err
	}
	for _, op := range operations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := ApplyEntityChange(ctx, tx, op, func(ctx context.Context, updateRequest NodeUpdateRequest) error {
			updateRequest.Policy = StoredNodeImages
			return tx.UpdateGraphNode(ctx, updateRequest)
		}, func(ctx context.Context, id NodeID) error { return tx.DeleteGraphNode(ctx, id, CascadeEdges) }); err != nil {
			return nil, err
		}
	}
	// A routed direct mutation already owns the share in ctx and transfers
	// it itself. Re-entering the read lock behind a queued snapshot would
	// stall that writer. Ordinary writes acquire only at publication.
	held, _ := ctx.Value(nativeWALKey{}).(*nativeWALAdmission)
	handedOff := false
	if walOwner != nil && walAdmission == nil && held == nil {
		if err := walOwner.mutationMu.RLockContext(ctx); err != nil {
			return nil, err
		}
		walAdmission = &nativeWALAdmission{owner: walOwner}
		defer func() {
			if !handedOff {
				walAdmission.releaseHeld()
			}
		}()
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		tx.mu.Unlock()
		return nil, err
	}
	tx.commitLogicalID = logicalID
	tx.clientDetached.Store(true)
	tx.mu.Unlock()
	ready := make(chan *PreparedEntityCommit, 1)
	finished := make(chan error, 1)
	go func() {
		var prepared *PreparedEntityCommit
		err := tx.PublishCommit(ctx, CommitPublication{AfterPublication: func() {
			if prepared != nil && prepared.afterPublication != nil {
				prepared.afterPublication()
			}
		}, prepare: func(preparationContext context.Context) error {
			if tx.schemaRuntime != nil || tx.knowledgeSchemaDirty {
				return ErrInvalidData
			}
			registry := tx.engine.storedEntityObservers.Load()
			countsOnly := registry != nil && (*registry)[tx.namespace].countsOnly
			operations := slices.Clone(tx.operations)
			changes, err := tx.engine.captureStoredEntityChanges(preparationContext, storedEntityCapture{staged: tx, countsOnly: countsOnly, preparedOperations: operations})
			if err != nil {
				return err
			}
			// After-images are private copies made by staging. The frame is
			// detached and parked, so retain them instead of cloning every
			// vector again. Before-image bodies and named vectors stay detached;
			// their chunk slices are already transaction-owned and immutable.
			// Reconciliation copies chunks before exposing them on caller input,
			// and public diagnostics and listener delivery retain separate copies.
			for i := range operations {
				if err := preparationContext.Err(); err != nil {
					return err
				}
				// A staged predecessor already belongs to this transaction. Later writes
				// replace that image, preserving the version held by this operation.
				// Count-only capture may already have detached this exact predecessor.
				if old := operations[i].OldNode; old != nil && !operations[i].nodePriorStaged && old == tx.operations[i].OldNode {
					operations[i].OldNode = copyNodeWithChunks(old, old.ChunkEmbeddings)
				}
				operations[i].OldEdge = copyEdge(operations[i].OldEdge)
			}
			nodes, edges, endpoints, err := tx.pendingEntityAuthorityKeysLocked(preparationContext)
			if err != nil {
				return err
			}
			schema, owner := tx.engine.GetSchemaForNamespace(tx.namespace), tx.ID
			prepared = &PreparedEntityCommit{engine: tx.engine, authorityOwner: tx.ID, mode: tx.commitMode, namespace: tx.namespace, logicalID: logicalID, operations: operations, changes: changes, countsOnly: countsOnly, decide: make(chan bool, 1), finished: finished}
			tx.preparedEntityCommit = prepared
			if walAdmission != nil {
				prepared.walMutationAdmission = walAdmission
				tx.walMutationAdmission = walAdmission
			}
			prepared.capture = tx.capture
			// Freeze only identity metadata while tx.mu is held. Retention
			// must not consult or capture the mutable transaction after close.
			footprint := entityAuthorityFootprint{nodes: nodes, edges: edges, endpoints: endpoints, nodeBodies: nodes, edgeBodies: edges}
			tx.appendMutationSourceAuthorityLocked(&footprint)
			prepared.retainAuthority = func(admission context.Context) (func(), error) {
				keyContext := admission
				entityKeys, err := entityCommitKeys(keyContext, footprint)
				if err != nil {
					return nil, err
				}
				releaseEntities, err := schema.acquireUniqueConstraintCommitLocks(admission, owner, entityKeys)
				if err != nil {
					return nil, err
				}
				var nodeImages []*Node
				var edgeImages []*Edge
				for _, op := range operations {
					if err := keyContext.Err(); err != nil {
						releaseEntities()
						return nil, err
					}
					if op.Node != nil {
						nodeImages = append(nodeImages, op.Node)
					}
					if op.OldNode != nil {
						nodeImages = append(nodeImages, op.OldNode)
					}
					if op.Edge != nil {
						edgeImages = append(edgeImages, op.Edge)
					}
					if op.OldEdge != nil {
						edgeImages = append(edgeImages, op.OldEdge)
					}
				}
				valueKeys, err := schema.appendConstraintValueKeys(keyContext, nil, nodeImages, edgeImages)
				if err != nil {
					releaseEntities()
					return nil, err
				}
				releaseValues, err := schema.acquireUniqueConstraintCommitLocks(admission, owner, valueKeys)
				if err != nil {
					releaseEntities()
					return nil, err
				}
				return func() { releaseValues(); releaseEntities() }, nil
			}
			prepared.markRecoveryPending = func() { schema.markCommitOwnerRecoveryPending(owner) }
			tx.commitReleaseAcceptedAuthority = func() { drainReleaseCallbacks(&prepared.hooksMu, &prepared.appliedHooks) }
			// The transaction stays parked, its lock released, until the
			// decision below; the journal owner measures its staged state in
			// that window, before a record of more than one frame is written
			// (storeValueLimitError, NOR-412).
			if !tx.acceptedApplication {
				prepared.parked = tx
			}
			// Frontend cleanup must never wait behind an accepted command.
			// Ownership is already detached, so ordinary methods reject it;
			// only this private native continuation may use the staged state.
			tx.mu.Unlock()
			ready <- prepared
			commit := <-prepared.decide
			tx.mu.Lock()
			if !commit {
				return errPreparedEntityDiscarded
			}
			// Success transfers the publication continuation to the accepted
			// terminal owner; PublishCommit selects its detached completion scope.
			tx.acceptedApplication = tx.acceptedApplication || prepared.accepted.Load()
			return nil
		}})
		if prepared == nil {
			// Cancellation can precede PublishCommit's first lock. The client
			// is already detached and cannot roll back this unaccepted frame.
			tx.mu.Lock()
			if tx.Status == TxStatusActive {
				tx.closeLocked(TxStatusRolledBack, true, nil)
			}
			tx.mu.Unlock()
		} else {
			state := CommitRecoveryPending
			if tx.Status == TxStatusCommitted {
				state = CommitApplied
			} else if tx.Status == TxStatusRolledBack && tx.badgerDB.oracle.failure() == nil {
				state = CommitDiscarded
			}
			prepared.terminal = CommitOutcome{State: state, Err: err}
		}
		finished <- err
	}()
	select {
	case prepared := <-ready:
		if ctx.Err() != nil {
			prepared.Abort()
			return nil, ctx.Err()
		}
		handedOff = true
		return prepared, nil
	case err := <-finished:
		return nil, err
	}
}

// RetainAcceptedAuthority transfers an additional reentrant hold to a durable
// command owner. Applied publication releases it before native listeners;
// recovery-pending commands retain it after an inner native rollback.
// The returned release is only for definite pre-record/log discard.
//
// The retention is cancellable only while acceptance is still abortable; a nil
// ctx retains non-cancellably. Accepted continuations use their own lifetime.
func (p *PreparedEntityCommit) RetainAcceptedAuthority(ctx context.Context) (func(), error) {
	if p.retainAuthority == nil {
		return func() {}, nil
	}
	release, err := p.retainAuthority(ctx)
	if err != nil {
		return nil, err
	}
	var once sync.Once
	releaseOnce := func() { once.Do(release) }
	p.hooksMu.Lock()
	p.appliedHooks = append(p.appliedHooks, releaseOnce)
	p.hooksMu.Unlock()
	p.accepted.Store(true)
	return releaseOnce, nil
}

// MarkRecoveryPending preserves accepted authority while making ordinary
// waiters fail with the existing conflict class, allowing a safe repair cut.
func (p *PreparedEntityCommit) MarkRecoveryPending() {
	if p.markRecoveryPending != nil {
		p.markRecoveryPending()
	}
}

// drainReleaseCallbacks retires a release set under its actual owner mutex,
// then invokes every callback after unlocking. Prepared ownership deliberately
// uses its own mutex: accepted publication must never wait on client tx.mu.
func drainReleaseCallbacks[C []func() | map[uniqueConstraintLockKey]func()](mu sync.Locker, slot *C) {
	mu.Lock()
	callbacks := *slot
	var empty C
	*slot = empty
	mu.Unlock()
	switch callbacks := any(&callbacks).(type) {
	case *[]func():
		for _, release := range *callbacks {
			release()
		}
	case *map[uniqueConstraintLockKey]func():
		for _, release := range *callbacks {
			release()
		}
	}
}

func (p *PreparedEntityCommit) Mode() EntityCommitMode { return p.mode }
