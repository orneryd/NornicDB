package heimdall

import (
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type bifrostConnectBarrier struct {
	*httptest.ResponseRecorder
	flushed chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (w *bifrostConnectBarrier) Flush() {
	w.once.Do(func() {
		close(w.flushed)
		<-w.resume
	})
	w.ResponseRecorder.Flush()
}

func TestBifrostPublishesConnectionBeforeConnectedFlush(t *testing.T) {
	bridge := NewBifrost(Config{BifrostEnabled: true})
	writer := &bifrostConnectBarrier{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan struct{}), resume: make(chan struct{})}
	registered := make(chan error, 1)
	go func() {
		registered <- bridge.registerClient("reader", writer, writer, nil, &BifrostMessage{Type: "connected", Timestamp: time.Now().Unix()})
	}()
	select {
	case <-writer.flushed:
	case <-time.After(time.Second):
		close(writer.resume)
		t.Fatal("initial connected message was not flushed")
	}
	// A client that can observe the connected event must already be in the
	// notification registry, even while that first flush is still in flight.
	assert.Equal(t, 1, bridge.ConnectionCount())
	sent := make(chan error, 1)
	go func() { sent <- bridge.SendNotification("info", "ready", "first-result") }()
	close(writer.resume)
	require.NoError(t, <-registered)
	require.NoError(t, <-sent)
	body := writer.Body.String()
	require.Contains(t, body, `"type":"connected"`)
	require.True(t, strings.Contains(body, "first-result"), "the first post-connect notification must not disappear")
	require.Less(t, strings.Index(body, `"type":"connected"`), strings.Index(body, "first-result"), "connected must remain the first event")
	bridge.UnregisterClient("reader")
}

func TestBifrostFailedConnectedWriteRestoresExistingClient(t *testing.T) {
	bridge := NewBifrost(Config{BifrostEnabled: true})
	prior := httptest.NewRecorder()
	require.NoError(t, bridge.registerClient("reader", prior, prior, nil, nil))
	failure := errors.New("initial writer failed")
	broken := &r4BifrostWriter{ResponseRecorder: httptest.NewRecorder(), write: func() error { return failure }}
	require.ErrorIs(t, bridge.registerClient("reader", broken, broken, nil, &BifrostMessage{Type: "connected"}), failure)
	require.Equal(t, 1, bridge.ConnectionCount())
	require.NoError(t, bridge.SendNotification("info", "ready", "prior-still-live"))
	require.Contains(t, prior.Body.String(), "prior-still-live")
	bridge.UnregisterClient("reader")
}

func TestBifrostAdmittedBroadcastDoesNotWriteAfterInitialFailure(t *testing.T) {
	bridge := NewBifrost(Config{BifrostEnabled: true})
	failure := errors.New("initial writer failed")
	entered, resume := make(chan struct{}), make(chan struct{})
	var writes atomic.Int32
	broken := &r4BifrostWriter{ResponseRecorder: httptest.NewRecorder(), write: func() error {
		if writes.Add(1) == 1 {
			close(entered)
			<-resume
			return failure
		}
		return nil
	}}
	admitted := make(chan struct{})
	registered := make(chan error, 1)
	go func() {
		registered <- bridge.registerClient("reader", broken, broken, func() bool { close(admitted); return true }, &BifrostMessage{Type: "connected"})
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(resume)
		t.Fatal("initial write did not begin")
	}
	sent := make(chan error, 1)
	go func() { sent <- bridge.SendNotification("info", "ready", "must-not-write") }()
	select {
	case <-admitted:
	case <-time.After(time.Second):
		close(resume)
		t.Fatal("broadcast was not admitted while initial write was pending")
	}
	close(resume)
	require.ErrorIs(t, <-registered, failure)
	require.ErrorIs(t, <-sent, failure)
	require.Equal(t, int32(1), writes.Load(), "the admitted broadcast must not use a failed response writer")
	require.Zero(t, bridge.ConnectionCount())
}
