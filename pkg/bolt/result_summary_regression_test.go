package bolt

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

type measuredFlushExecutor struct{ *mockExecutor }

func (*measuredFlushExecutor) SetDeferFlush(bool) {}
func (*measuredFlushExecutor) Flush() error       { time.Sleep(6 * time.Millisecond); return nil }

func TestBoltResultTimesMeasureWork(t *testing.T) {
	for _, finish := range []byte{MsgPull, MsgDiscard} {
		conn := &mockConn{}
		s := newTestSession(conn, &measuredFlushExecutor{&mockExecutor{executeFunc: func(context.Context, string, map[string]any) (*QueryResult, error) {
			time.Sleep(5 * time.Millisecond)
			return &QueryResult{Columns: []string{"x"}}, nil
		}}})
		summary := func(message byte, body []byte, key string, minimum int64) {
			t.Helper()
			conn.writeData = nil
			require.NoError(t, s.dispatchMessage(message, body))
			require.Greater(t, len(conn.writeData), 4)
			require.Equal(t, MsgSuccess, conn.writeData[3])
			meta, _, err := decodePackStreamMap(conn.writeData, 4)
			require.NoError(t, err)
			require.GreaterOrEqual(t, meta[key], minimum, key)
		}
		summary(MsgRun, gh769RunBody(t, "RETURN 1"), "t_first", 5)
		s.pendingFlush = true
		summary(finish, nil, "t_last", 6)
	}
}

func TestBoltInterruptedPipelineSummaries(t *testing.T) {
	conn := &mockConn{}
	var s *Session
	s = newTestSession(conn, &mockExecutor{executeFunc: func(ctx context.Context, q string, _ map[string]any) (*QueryResult, error) {
		if q == "CREATE (:Event)" {
			s.cancelActiveRun(MsgReset)
			return nil, ctx.Err()
		}
		return &QueryResult{Columns: []string{"x"}}, nil
	}})
	for _, step := range []struct {
		request, response byte
		body              []byte
	}{
		{MsgRun, MsgIgnored, gh769RunBody(t, "CREATE (:Event)")},
		{MsgPull, MsgIgnored, nil},
		{MsgRun, MsgIgnored, gh769RunBody(t, "RETURN 1")},
		{MsgReset, MsgSuccess, nil},
		{MsgRun, MsgSuccess, gh769RunBody(t, "RETURN 2")},
	} {
		conn.writeData = nil
		require.NoError(t, s.dispatchMessage(step.request, step.body))
		require.Greater(t, len(conn.writeData), 4, "request %#x", step.request)
		require.Equal(t, step.response, conn.writeData[3])
		if step.response == MsgIgnored {
			require.Equal(t, []byte{0, 2, 0xb0, MsgIgnored, 0, 0}, conn.writeData)
		}
	}
}
