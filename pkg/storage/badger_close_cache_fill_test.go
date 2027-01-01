package storage

import (
	"bytes"
	"fmt"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
	"runtime"
	"testing"
	"time"
)

func TestCacheFillCannotRepublishAfterClose(t *testing.T) {
	ctx := t.Context()
	o := BadgerOptions{DataDir: t.TempDir(), LowMemory: true}
	b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(o))
	require.NoError(t, err)
	_, err = b.CreateNode(ctx, &Node{ID: "db:n"})
	require.NoError(t, err)
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "db:e", StartNode: "db:n", EndNode: "db:n", Type: "T"}))
	require.NoError(t, b.Close())
	b, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(o))
	require.NoError(t, err)
	defer b.Close()
	// Hold one publication mutex until both public calls reach it.
	parked := func(name string) bool {
		buf := make([]byte, 4<<20)
		return bytes.Contains(buf[:runtime.Stack(buf, true)], []byte("(*BadgerEngine)."+name+"("))
	}
	b.durableCaches.mu.Lock()
	locked := true
	defer func() {
		if locked {
			b.durableCaches.mu.Unlock()
		}
	}()
	read := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				read <- fmt.Errorf("read panic %v", r)
			}
		}()
		edges, e := b.GetEdgesByType(ctx, "T")
		if e == nil && len(edges) != 1 {
			e = fmt.Errorf("first read %v", edges)
		}
		read <- e
	}()
	require.Eventually(t, func() bool { return parked("edgeTypeCacheFill") }, 3*time.Second, 10*time.Millisecond, "read did not reach fill")
	closeDone := make(chan error, 1)
	go func() { closeDone <- b.Close() }()
	require.Eventually(t, func() bool { return parked("releaseClosedStateLocked") }, 3*time.Second, 10*time.Millisecond, "close did not reach final map release")
	b.durableCaches.mu.Unlock()
	locked = false
	require.NoError(t, <-closeDone)
	readErr := <-read
	edges, e := b.GetEdgesByType(ctx, "T")
	t.Logf("initial read=%v after close entries=%d charge=%d read rows=%d err=%v", readErr, len(b.edgeTypeCache), b.edgeTypeCacheBytes, len(edges), e)
	require.NoError(t, readErr)
	require.ErrorIs(t, e, ErrStorageClosed)
	require.Empty(t, b.edgeTypeCache)
}
