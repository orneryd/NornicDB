package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A queue of writers for one key must make progress at the cost of handing
// off the key, rather than rewalking the entire wait-for graph on every wake.
func TestUniqueLockContendedQueueDrains(t *testing.T) {
	const writers = 400
	sm := &SchemaManager{}
	key := uniqueConstraintLockKey{label: "Queue", property: "id", value: "shared"}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	holderRelease, err := sm.acquireUniqueConstraintCommitLocks(ctx, "holder", []uniqueConstraintLockKey{key})
	require.NoError(t, err)
	var once sync.Once
	releaseHolder := func() { once.Do(holderRelease) }
	defer releaseHolder()

	done := make(chan error, writers)
	for i := range writers {
		go func() {
			release, err := sm.acquireUniqueConstraintCommitLocks(ctx, fmt.Sprintf("writer-%d", i), []uniqueConstraintLockKey{key})
			if err == nil {
				release()
			}
			done <- err
		}()
	}
	require.Eventually(t, func() bool {
		_, waiting := uniqueKeyLockRegistrySizes(sm)
		return waiting == writers
	}, 10*time.Second, time.Millisecond)
	start := time.Now()
	releaseHolder()
	for range writers {
		require.NoError(t, <-done)
	}
	require.Less(t, time.Since(start), 8*time.Second)
	locks, waiting := uniqueKeyLockRegistrySizes(sm)
	require.Zero(t, locks)
	require.Zero(t, waiting)
}
