package nornicdb

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/storage"
	"time"
)

// A selection binds the provider/resolver and generation together BEFORE any
// capability query, claim or provider call. Setters cannot relabel old work.
type embeddingSelection struct {
	provider   embed.Embedder
	resolver   func(storage.NodeID) (embed.Embedder, error)
	generation uint64
}

type recentNodeEmbedding struct {
	at       time.Time
	revision storage.EmbeddingBodyRevision
}

type nodeEmbeddingAttempt struct {
	selection   embeddingSelection
	token       *storage.EmbeddingAttempt
	invalidated bool
	markTaken   bool          // a search has removed its mark from the pending index, guarded by claimMu
	parking     chan struct{} // closed on release of a terminal write, guarded by claimMu
}

func (ew *EmbedWorker) selectEmbeddingProvider() embeddingSelection {
	ew.mu.Lock()
	defer ew.mu.Unlock()
	return embeddingSelection{ew.embedder, ew.embedderResolver, ew.embeddingEpoch.Load()}
}

func (ew *EmbedWorker) embeddingSelection(selections []embeddingSelection) embeddingSelection {
	if len(selections) != 0 {
		return selections[0]
	}
	return ew.selectEmbeddingProvider()
}

func (ew *EmbedWorker) resolveAttemptEmbedder(node *storage.Node) (embed.Background, error) {
	ew.claimMu.Lock()
	attempt := ew.claimedNodes[string(node.ID)]
	ew.claimMu.Unlock()
	if attempt == nil {
		return embed.Background{}, storage.ErrEmbeddingSourceChanged
	}
	return attempt.selection.resolve(node.ID)
}

// bindNodeAttemptLocked is the sole writer of claim identity. The token is
// private to this body snapshot and is preserved by all storage decorators.
func (ew *EmbedWorker) bindNodeAttemptLocked(node *storage.Node, selection embeddingSelection) {
	if ew.claimedNodes == nil {
		ew.claimedNodes = make(map[string]*nodeEmbeddingAttempt)
	}

	ew.inFlight.Add(1)
	ew.claimSequence++
	attempt := &nodeEmbeddingAttempt{selection: selection}
	attempt.token = storage.NewEmbeddingAttempt(selection.generation, ew.claimSequence, node.EmbeddingRevision(), func() (func(), bool) {
		ew.claimMu.Lock()
		if ew.claimedNodes[string(node.ID)] != attempt || !ew.validNodeClaimLocked(node.ID) || ew.ctx.Err() != nil {
			ew.claimMu.Unlock()
			return nil, false
		}
		return ew.claimMu.Unlock, true
	}, func(authoritative *storage.Node) {
		// Keep DLQ ownership, deadlines and drain accounting until storage
		// accepts and delivers the outcome, including a terminal marker.
		ew.dropNodeEmbeddingRetry(node.ID)
		if failed, _ := authoritative.EmbedMeta["embedding_failed"].(bool); failed {
			ew.parked.Add(1)
			return
		}
		if len(authoritative.ChunkEmbeddings) == 0 {
			return
		} // explicit reset
		if authoritative.ID != node.ID {
			copy := *authoritative
			copy.ID = node.ID
			authoritative = &copy
		}
		// Queued delivery may have yielded to a listener changing providers.
		if selection.generation != ew.embeddingEpoch.Load() {
			return
		}
		if ew.onEmbedded != nil {
			ew.onEmbedded(authoritative)
		}
		ew.processed.Add(1)
		ew.markRecentlyProcessed(authoritative)
	})
	attempt.token.RequireExactBody = interruptedCallerAttempt(node) || ew.callerJobs[string(node.ID)] != nil
	ew.claimedNodes[string(node.ID)] = attempt
	node.SetEmbeddingAttempt(attempt.token)
}

// commitNodeOutcome is the ONLY worker storage-write route for successful
// vectors, terminal failures and administrative resets. Storage validates the
// attempt at final acceptance and owns both notifications and worker callbacks.
func (ew *EmbedWorker) commitNodeOutcome(node *storage.Node) error {
	if node == nil || node.EmbeddingAttempt() == nil {
		return storage.ErrEmbeddingSourceChanged
	}
	return storage.PersistEmbeddingOutcomeWithProvider(context.WithoutCancel(ew.ctx), node, ew.providerWriteMu.RLocker(), func(ctx context.Context) error {
		if !node.EmbeddingAttempt().IsCurrent() {
			return storage.ErrEmbeddingSourceChanged
		}
		engine := ew.storage
		if routed, ok := engine.(*embeddingQueueStorage); ok {
			// The answer to a request that left before its database was stopped is kept.
			var err error
			engine, err = routed.openStoreForNode(node.ID)
			if err != nil {
				return err
			}
		}
		sidecar, ok := engine.(storage.EmbeddingSidecarUpdater)
		if !ok {
			return fmt.Errorf("storage engine %T does not support embedding sidecar writes", engine)
		}
		return sidecar.UpdateNodeEmbeddingSidecar(ctx, node)
	})
}

// PendingEmbeddingsCount is the canonical drain view: MAIN union active claims
// union every nonterminal DLQ entry, each only if the decision lets it count: not if its
// database is stopped or switched off. The durable owner excludes IDs already
// counted here, including updates that have put an active/DLQ ID back in MAIN.
// It reads no node but a failed one that was written since: the storage tells the queue
// which ones are gone (nodesGone) and which were written (nodeWritten).
func (ew *EmbedWorker) PendingEmbeddingsCount() int {
	if ew == nil {
		return 0
	}
	count, _ := ew.readPendingEmbeddingsCount(ew.generation().Context())
	return count
}

func (ew *EmbedWorker) readPendingEmbeddingsCount(ctx context.Context) (int, error) {
	if ew == nil || ew.storage == nil {
		return 0, nil
	}
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	return ew.pendingEmbeddingsCountLocked(ctx)
}

// pendingEmbeddingsCountLocked requires claimMu.
func (ew *EmbedWorker) pendingEmbeddingsCountLocked(ctx context.Context) (int, error) {
	ew.applyNodeUpdatesLocked()
	count := 0
	for id := range ew.claimedNodes {
		if ew.decide(storage.NodeID(id), nil).pending() {
			count++
		}
	}
	for id := range ew.nodeRetries {
		if _, claimed := ew.claimedNodes[string(id)]; !claimed && ew.decide(id, nil).pending() {
			count++
		}
	}
	var accept func([]byte) bool
	if len(ew.claimedNodes)+len(ew.nodeRetries) > 0 || ew.embeddingAdmission.Load() != nil {
		databases := storage.EmbeddingDatabaseFilter{Admits: func(id storage.NodeID) bool { return ew.decide(id, nil).pending() }}
		accept = func(id []byte) bool {
			_, claimed := ew.claimedNodes[string(id)]
			_, queued := ew.nodeRetries[storage.NodeID(id)]
			return !claimed && !queued && databases.Allows(id)
		}
	}
	queued, err := storage.ReadPendingEmbeddingCount(ctx, ew.storage, accept)
	return count + queued, err
}

func (ew *EmbedWorker) commitNodeReset(node *storage.Node, job *callerEmbeddingJob) error {
	selection := ew.selectEmbeddingProvider()
	ew.claimMu.Lock()
	if _, claimed := ew.claimedNodes[string(node.ID)]; claimed {
		ew.claimMu.Unlock()
		return storage.ErrEmbeddingSourceChanged
	}
	ew.bindNodeAttemptLocked(node, selection)
	ew.claimMu.Unlock()
	err := ew.commitNodeOutcome(node)
	if err != nil {
		job = nil
	}
	ew.releaseNodeClaim(node.ID, job)
	return err
}

func (selection embeddingSelection) resolve(id storage.NodeID) (embed.Background, error) {
	if selection.resolver != nil {
		provider, err := selection.resolver(id)
		if err != nil || provider != nil {
			return embed.InBackground(provider), err
		}
	}
	return embed.InBackground(selection.provider), nil
}

// Rejected outcomes invalidate their attempt; only release transfers its ID
// back to MAIN. No publisher may independently enqueue a second copy.
func (ew *EmbedWorker) rejectNodeOutcome(id storage.NodeID) {
	ew.claimMu.Lock()
	defer ew.claimMu.Unlock()
	if attempt := ew.claimedNodes[string(id)]; attempt != nil {
		attempt.invalidated = true
	}
	ew.dropNodeEmbeddingRetryLocked(id)
	ew.noteWrittenLocked(id)
}
