package storage

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// A worker busy replaying the captured generation can receive a flush wake
// after newer writes have entered the active one. That wake should drain
// the captured work, leaving later writes on their own rotation schedule.
func TestWriteBehindFlushWakePreservesLaterGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replay := newBlockingApply()
		w := NewWriteBehindBuffer(time.Hour, 2, replay.fn)
		defer w.Close()
		w.SetDelayBounds(time.Hour, time.Hour)
		appendNode := func(id string) {
			require.NoError(t, w.Append(BufferedMutation{Kind: BufferedOpNode, Node: bufferedTestNode(id, nil)}))
		}
		appendNode("first")
		appendNode("second")
		<-replay.started // threshold rotated the first generation
		done := make(chan error, 1)
		go func() { done <- w.flushContext(context.Background(), true, true) }()
		synctest.Wait() // flush wake queued while the first replay is blocked
		appendNode("later")
		close(replay.release)
		require.NoError(t, <-done)
		synctest.Wait()
		require.Equal(t, 1, replay.appliedCount(), "the earlier flush rotated a later active generation")
		require.Equal(t, 1, w.PendingOps())
		time.Sleep(time.Hour)
		synctest.Wait()
		require.Equal(t, 2, replay.appliedCount(), "timer must still rotate")
		require.Zero(t, w.PendingOps())
		appendNode("forced")
		require.NoError(t, w.Flush())
		require.Equal(t, 3, replay.appliedCount(), "manual flush must still rotate")
	})
}
