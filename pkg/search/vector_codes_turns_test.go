//go:build unix && !nommap

package search

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A store that is filled all the time does not keep the others from their codes.
func TestMakersOfRowCodesTakeTurns(t *testing.T) {
	needsCodes(t)
	const dims = 16
	random := rand.New(rand.NewSource(14))
	vec := randomVector(random, dims)
	open := func(rows int) *VectorFileStore {
		store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dims)
		require.NoError(t, err)
		ctx, stop := context.WithCancel(context.Background())
		t.Cleanup(func() {
			stop()
			require.Eventually(t, func() bool { return !makerBusy(store) }, 10*time.Second, time.Millisecond)
			_ = store.Close()
		})
		store.background = func(work func(context.Context)) bool { go work(ctx); return true }
		for i := range rows {
			require.NoError(t, store.Add(fmt.Sprint(i), vec))
		}
		return store
	}
	busy, other := open(4*exactBlock), open(3*exactBlock)
	stop, filled := make(chan struct{}), make(chan int, 1)
	end := sync.OnceValue(func() int { close(stop); return <-filled })
	defer end()
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				filled <- i
				return
			default:
				_ = busy.Add(fmt.Sprint("later", i), vec)
			}
		}
	}()
	busy.wantRowCodes()
	require.Eventually(t, func() bool { return codedRows(busy) > 0 }, 10*time.Second, 100*time.Microsecond)
	other.wantRowCodes()
	require.Eventually(t, func() bool { return codedRows(other) == 3*exactBlock }, 10*time.Second, time.Millisecond)
	require.NotZero(t, end())
	require.Eventually(t, func() bool {
		busy.wantRowCodes()
		_, rows, _ := busy.stateVersion()
		return codedRows(busy) == rows/exactBlock*exactBlock
	}, time.Minute, time.Millisecond, "the rows that came meanwhile have their turn")
}
