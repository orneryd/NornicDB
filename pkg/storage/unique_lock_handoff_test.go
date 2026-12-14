package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Hold the first waiter between registration and sleep. This forces a
// newcomer to see a free key while the notified owner has yet to run.
func TestUniqueLockNoBarging(t *testing.T) {
	for i, key := range []uniqueConstraintLockKey{{label: "U", property: "id", value: "one"}, entityWriteLockKey(bufferedNodeEntity, "nornic:one"), entityWriteLockKey(bufferedEdgeEntity, "nornic:edge")} {
		label, _ := key.names()
		t.Run(label, func(t *testing.T) {
			sm := &SchemaManager{}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			keys := []uniqueConstraintLockKey{key}
			release, err := sm.acquireUniqueConstraintCommitLocks(ctx, "holder", keys)
			require.NoError(t, err)
			defer release()
			registered, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			defer unblock()
			restore := SetUniqueKeyLockWaitHookForTesting(func() { close(registered); <-resume })
			defer restore()
			done := make(chan error, 1)
			go func() {
				release, err := sm.acquireUniqueConstraintCommitLocks(ctx, "first", keys)
				if err == nil {
					release()
				}
				done <- err
			}()
			select {
			case <-registered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			restore()
			release()
			// Cancel only once the late request actually has to wait.
			late, stop := context.WithCancel(ctx)
			defer stop()
			reset := SetUniqueKeyLockWaitHookForTesting(stop)
			var after func()
			if i == 0 {
				after, err = sm.acquireUniqueConstraintCommitLocks(late, "late", keys)
			} else {
				var request uniqueConstraintLockRequest
				request, _, err = sm.acquireEntityWriteLock(late, "late", key, nil)
				if err == nil {
					after = func() { sm.releaseEntityWriteLocks("late", []entityWriteLock{{request: request}}) }
				}
			}
			reset()
			if after != nil {
				after()
			}
			unblock()
			require.NoError(t, <-done)
			require.ErrorIs(t, err, context.Canceled)
			locks, waits := uniqueKeyLockRegistrySizes(sm)
			require.Zero(t, locks)
			require.Zero(t, waits)
		})
	}
}

// A writer waits for every earlier reader, including a reader behind
// another compatible reader. A cycle through the second one must be seen.
func TestUniqueLockQueuedReaderCycle(t *testing.T) {
	first := &constraintWaiter{owner: "r1", shared: true}
	first.next = &constraintWaiter{owner: "r2", shared: true, next: &constraintWaiter{owner: "w"}}
	key := &uniqueConstraintCommitLock{waiting: first}
	other := &uniqueConstraintCommitLock{owner: "w"}
	sm := &SchemaManager{uniqueConstraintLockWaits: map[string]*uniqueConstraintCommitLock{"r2": other}}
	require.True(t, sm.uniqueConstraintLockWaitClosesCycleLocked("w", key, false))
	require.False(t, sm.uniqueConstraintLockWaitClosesCycleLocked("w", key, true))
	require.False(t, sm.uniqueConstraintLockWaitClosesCycleLocked("r1", key, false))
}
