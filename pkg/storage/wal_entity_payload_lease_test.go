package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWALDurablePayloadLease(t *testing.T) {
	for _, parked := range []bool{false, true} {
		name := "initial"
		if parked {
			name = "parked"
		}
		t.Run(name, func(t *testing.T) {
			b := newTestEngine(t)
			tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, tx.SetNamespace("test"))
			id := NodeID("test:lease")
			_, err = tx.CreateNode(t.Context(), &Node{ID: id, Properties: map[string]any{"state": "recorded"}})
			require.NoError(t, err)
			p, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: tx.ID})
			require.NoError(t, err)
			defer p.Abort()

			// An oversized encoder is privately retired on release, avoiding
			// sync.Pool reuse while overwriting the retired test bytes.
			encoder := new(valueEncoder)
			encoder.buffer.Grow(defaultSnapshotRecordSize + 1)
			h, payload, err := acceptEntityCommit(t.Context(), b, EntityTransactionRequest{Prepared: p}, encoder)
			require.NoError(t, err)
			defer h.Settled()
			if parked {
				require.True(t, h.begin())
				h.park(context.Canceled)
			}
			lease := walEntityPayloadLease{encoder: encoder, data: payload}
			if parked {
				require.NoError(t, lease.apply(t.Context(), h))
			} else {
				submitter := &parkedAcceptedSubmitter{Engine: b, entered: make(chan struct{}), release: make(chan struct{}), returned: make(chan struct{})}
				h.inner = submitter
				done := make(chan error, 1)
				go func() { done <- lease.apply(t.Context(), h) }()
				var once sync.Once
				unblock := func() { once.Do(func() { close(submitter.release) }) }
				defer unblock()
				select {
				case <-submitter.entered:
				case <-time.After(5 * time.Second):
					t.Fatal("native submission did not enter")
				}
				// The handoff and this check happen before the submitter
				// unblocks, so the worker cannot have returned yet.
				early := lease.encoder == nil && lease.data == nil
				if early {
					clear(payload)
				}
				unblock()
				require.NoError(t, <-done)
				require.True(t, early, "native submission retained the encoder or the serialized bytes")
			}
			require.Nil(t, lease.encoder)
			require.Nil(t, lease.data)
			node, err := b.GetStoredNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, "recorded", node.Properties["state"])
		})
	}
}
