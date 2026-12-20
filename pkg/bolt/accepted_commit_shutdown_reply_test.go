package bolt

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type shutdownDeadlineProbe struct {
	net.Conn
	installed      chan struct{}
	writeInstalled chan struct{}
	once           sync.Once
	writeOnce      sync.Once
	mu             sync.Mutex
	readDeadline   time.Time
	writeDeadline  time.Time
}

func (c *shutdownDeadlineProbe) SetDeadline(deadline time.Time) error {
	err := c.Conn.SetDeadline(deadline)
	c.once.Do(func() { close(c.installed) })
	return err
}

func (c *shutdownDeadlineProbe) SetReadDeadline(deadline time.Time) error {
	err := c.Conn.SetReadDeadline(deadline)
	c.mu.Lock()
	c.readDeadline = deadline
	c.mu.Unlock()
	c.once.Do(func() { close(c.installed) })
	return err
}

func (c *shutdownDeadlineProbe) SetWriteDeadline(deadline time.Time) error {
	err := c.Conn.SetWriteDeadline(deadline)
	c.mu.Lock()
	c.writeDeadline = deadline
	c.mu.Unlock()
	c.writeOnce.Do(func() { close(c.writeInstalled) })
	return err
}

func TestShutdownAllowsAcceptedRunReplyToReachBoltClient(t *testing.T) {
	serverSide, clientSide := net.Pipe()
	t.Cleanup(func() { _ = serverSide.Close(); _ = clientSide.Close() })
	serverConn := &shutdownDeadlineProbe{Conn: serverSide, installed: make(chan struct{}), writeInstalled: make(chan struct{})}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseRun := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseRun)
	executor := &mockExecutor{executeFunc: func(context.Context, string, map[string]any) (*QueryResult, error) {
		close(entered)
		<-release
		return &QueryResult{Columns: []string{"n"}, Rows: [][]any{{int64(1)}}}, nil
	}}
	session := newTestSession(serverConn, executor)
	server := session.server
	stopInterrupt := server.interruptConnection(serverConn)
	t.Cleanup(stopInterrupt)
	require.NoError(t, clientSide.SetReadDeadline(time.Now().Add(3*time.Second)))
	done := make(chan error, 1)
	go func() {
		done <- session.handleRun(BuildRunMessage("CREATE (:AcceptedReply) RETURN 1 AS n", nil, nil)[2:])
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("RUN did not reach its accepted-result barrier")
	}
	server.BeginShutdown()
	select {
	case <-serverConn.installed:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not install its connection interrupt")
	}
	releaseRun()
	require.NoError(t, ReadSuccess(t, clientSide), "an accepted write must not lose its RUN acknowledgement to orderly shutdown")
	require.NoError(t, <-done)
}

func TestLifetimeConnShutdownKeepsReplyGraceBounded(t *testing.T) {
	serverSide, clientSide := net.Pipe()
	t.Cleanup(func() { _ = serverSide.Close(); _ = clientSide.Close() })
	probe := &shutdownDeadlineProbe{Conn: serverSide, installed: make(chan struct{}), writeInstalled: make(chan struct{})}
	server := New(DefaultConfig(), &mockExecutor{})
	native := &lifetimeConn{Conn: probe, owner: server.lifetime()}
	stopInterrupt := server.interruptConnection(native)
	t.Cleanup(stopInterrupt)
	server.BeginShutdown()
	select {
	case <-probe.writeInstalled:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not bound pending writes")
	}
	probe.mu.Lock()
	firstWriteDeadline := probe.writeDeadline
	probe.mu.Unlock()
	require.WithinDuration(t, time.Now().Add(boltShutdownReplyGrace), firstWriteDeadline, time.Second)
	require.NoError(t, native.SetWriteDeadline(time.Now().Add(time.Hour)))
	require.NoError(t, native.SetReadDeadline(time.Now().Add(time.Hour)))
	probe.mu.Lock()
	defer probe.mu.Unlock()
	require.Equal(t, firstWriteDeadline, probe.writeDeadline, "late transport budget must not extend shutdown")
	require.LessOrEqual(t, probe.readDeadline.Sub(time.Now()), time.Second, "late transport budget must not reopen reads")
}
