package storage

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestWALDeleteByPrefixWaitUsesCallerOrOwnerLifetime(t *testing.T) {
	for _, mode := range []string{"caller_cancel", "owner_close"} {
		t.Run(mode, func(t *testing.T) {
			t.Cleanup(config.WithWALEnabled())
			wal, err := NewWAL(t.TempDir(), nil)
			require.NoError(t, err)
			owner := NewWALEngine(newTestMemoryEngine(t), wal)
			t.Cleanup(func() { require.NoError(t, owner.Close()) })
			require.NoError(t, owner.mutationMu.LockContext(t.Context()))
			locked := true
			t.Cleanup(func() {
				if locked {
					owner.mutationMu.Unlock()
				}
			})
			waiting := make(chan struct{}, 1)
			t.Cleanup(setAdmissionWaitObserver(func(lock any, _ context.Context) {
				if lock == &owner.mutationMu {
					select {
					case waiting <- struct{}{}:
					default:
					}
				}
			}))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				if mode == "caller_cancel" {
					_, _, err := owner.DeleteByPrefixContext(ctx, "partial")
					result <- err
					return
				}
				_, _, err := owner.DeleteByPrefix("partial")
				result <- err
			}()
			select {
			case <-waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("delete never reached the mutation barrier")
			}
			if mode == "caller_cancel" {
				cancel()
			} else {
				closed := make(chan error, 1)
				go func() { closed <- owner.Close() }()
				select {
				case err := <-closed:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("owner close did not retire the waiting delete")
				}
			}
			select {
			case err := <-result:
				if mode == "caller_cancel" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.ErrorIs(t, err, ErrStorageClosed)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("delete did not stop after its lifetime ended")
			}
			owner.mutationMu.Unlock()
			locked = false
		})
	}
}
