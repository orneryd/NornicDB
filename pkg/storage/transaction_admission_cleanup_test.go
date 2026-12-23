package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMergeAllowsExclusiveMaintenanceBeforeCommit(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	tx := beginMergeKeyTx(t, engine)
	defer tx.Rollback()
	require.NoError(t, tx.PrepareMergeNodeForWrite(t.Context(), []string{"U"}, mergeKeyProps(1)))
	require.NotEmpty(t, tx.mergeKeyReleases)
	_, err := tx.CreateNode(t.Context(), &Node{ID: "test:kept", Labels: []string{"U"}, Properties: mergeKeyProps(1)})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, _, err = engine.deleteByPrefixContext(ctx, "other:")
	require.NoError(t, err)
	require.NoError(t, engine.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) { return nil, nil }, nil))
	require.NotEmpty(t, tx.mergeKeyReleases)
	require.NoError(t, tx.Commit())
	node, err := engine.GetNode(t.Context(), "test:kept")
	require.NoError(t, err)
	require.Equal(t, int64(1), node.Properties["k"])
}

func TestMergeRejectsCommitAcrossNamespaceRetirement(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	tx := beginMergeKeyTx(t, engine)
	defer tx.Rollback()
	require.NoError(t, tx.PrepareMergeNodeForWrite(t.Context(), []string{"U"}, mergeKeyProps(1)))
	_, err := tx.CreateNode(t.Context(), &Node{ID: "test:retired", Labels: []string{"U"}, Properties: mergeKeyProps(1)})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, _, err = engine.deleteByPrefixContext(ctx, "test:")
	require.NoError(t, err)
	require.ErrorIs(t, tx.CommitContext(ctx), ErrConflict)
	_, err = engine.GetNode(t.Context(), "test:retired")
	require.ErrorIs(t, err, ErrNotFound)
}

// Cancel only after the public handle has handed ownership to preparation.
type cancelOnDetachContext struct {
	context.Context
	tx     *BadgerTransaction
	cancel context.CancelFunc
}

func (c cancelOnDetachContext) Err() error {
	if c.tx.clientDetached.Load() {
		c.cancel()
	}
	return c.Context.Err()
}

func TestDetachedPreparationCancellationReleasesTransaction(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	tx := beginMergeKeyTx(t, engine)
	require.NoError(t, tx.PrepareMergeNodeForWrite(t.Context(), []string{"U"}, mergeKeyProps(1)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p, err := tx.PrepareEntityCommit(cancelOnDetachContext{ctx, tx, cancel}, EntityCommitRequest{LogicalID: tx.ID})
	if p != nil {
		p.Abort()
	}
	if tx.Status == TxStatusActive {
		defer func() { tx.mu.Lock(); defer tx.mu.Unlock(); tx.closeLocked(TxStatusRolledBack, true, nil) }()
	}
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, TxStatusRolledBack, tx.Status)
	require.Empty(t, tx.mergeKeyReleases)
}

func TestSchemaWALAdmissionPrecedesSchemaLocks(t *testing.T) {
	for _, kind := range []string{"tokens", "range", "fulltext", "direct"} {
		t.Run(kind, func(t *testing.T) {
			base, wal, owner, _ := acceptedCloseFixture(t)
			sm := base.GetSchemaForNamespace("test")
			waiting := make(chan struct{}, 1)
			defer setAdmissionWaitObserver(func(lock any, _ context.Context) {
				if lock == &owner.mutationMu {
					select {
					case waiting <- struct{}{}:
					default:
					}
				}
			})()
			owner.mutationMu.Lock()
			done := make(chan error, 1)
			go func() {
				switch kind {
				case "direct":
					done <- base.persistSchemaDefinition(nil, "test", &SchemaDefinition{})
				case "tokens":
					done <- sm.RegisterTokens(t.Context(), []string{"U"}, []string{"LINK"})
				case "range":
					done <- sm.AddRangeIndex("idx", "U", "k")
				case "fulltext":
					done <- sm.AddFulltextIndex("idx", []string{"U"}, []string{"k"}, ConstraintEntityNode)
				}
			}()
			select {
			case <-waiting:
			case err := <-done:
				owner.mutationMu.Unlock()
				t.Fatalf("mutation completed before release: %v", err)
			case <-time.After(3 * time.Second):
				owner.mutationMu.Unlock()
				t.Fatal("mutation never reached snapshot barrier")
			}
			readable := sm.mu.TryRLock()
			if readable {
				sm.mu.RUnlock()
			}
			publishable := sm.publicationGate.TryLock()
			if publishable {
				sm.publicationGate.Unlock()
			}
			owner.mutationMu.Unlock()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("schema mutation did not resume")
			}
			require.True(t, readable)
			require.True(t, publishable)
			entries := walClientEntries(t, wal)
			require.Len(t, entries, 1)
			require.Equal(t, OpSchemaDefinition, entries[0].Operation)
		})
	}
}
