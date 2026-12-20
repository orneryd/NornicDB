package bolt

import (
	"bufio"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestMalformedRunIsCountedAsFailureAndDecodeError(t *testing.T) {
	registry := prometheus.NewRegistry()
	bag := observability.NewBoltMetrics(registry)
	server := New(DefaultConfig(), fakeQueryExecutor{})
	server.SetBoltMetrics(bag)
	session := &Session{
		server:        server,
		executor:      fakeQueryExecutor{},
		writer:        bufio.NewWriter(io.Discard),
		version:       0x0500,
		helloReceived: true,
		authenticated: true,
	}
	require.NoError(t, session.dispatchMessage(MsgRun, []byte{0xC7}))
	require.Equal(t, float64(1), testutil.ToFloat64(bag.MessagesTotal.WithLabelValues("run", "error")))
	require.Equal(t, float64(0), testutil.ToFloat64(bag.MessagesTotal.WithLabelValues("run", "success")))
	require.Equal(t, float64(1), testutil.ToFloat64(bag.PackstreamDecodeErrors.WithLabelValues("wrong_type")))
	require.NoError(t, session.dispatchMessage(MsgReset, nil))
	require.Equal(t, float64(1), testutil.ToFloat64(bag.MessagesTotal.WithLabelValues("reset", "success")))
	require.Zero(t, testutil.ToFloat64(bag.MessagesTotal.WithLabelValues("reset", "error")))
	require.Equal(t, float64(1), testutil.ToFloat64(bag.PackstreamDecodeErrors.WithLabelValues("wrong_type")))
}

func TestRejectedRunCountsAsErrorWithoutDecodeError(t *testing.T) {
	registry := prometheus.NewRegistry()
	bag := observability.NewBoltMetrics(registry)
	executor := &mockExecutor{executeFunc: func(context.Context, string, map[string]any) (*QueryResult, error) {
		return nil, errors.New("query rejected")
	}}
	session := newTestSession(&mockConn{}, executor)
	session.server.SetBoltMetrics(bag)
	session.helloReceived = true
	session.authenticated = true
	require.NoError(t, session.dispatchMessage(MsgRun, buildRunMessageData("RETURN 1", nil, nil)))
	require.Equal(t, float64(1), testutil.ToFloat64(bag.MessagesTotal.WithLabelValues("run", "error")))
	require.Zero(t, testutil.ToFloat64(bag.MessagesTotal.WithLabelValues("run", "success")))
	require.Zero(t, histogramCountVec(t, registry, "nornicdb_bolt_packstream_decode_errors_total"))
}

func TestMalformedBolt51LogonPublishesDecodeFailure(t *testing.T) {
	registry := prometheus.NewRegistry()
	bag := observability.NewBoltMetrics(registry)
	server := New(DefaultConfig(), fakeQueryExecutor{})
	server.SetBoltMetrics(bag)
	session := &Session{
		server:        server,
		executor:      fakeQueryExecutor{},
		writer:        bufio.NewWriter(io.Discard),
		version:       BoltV5_1,
		helloReceived: true,
	}
	require.ErrorIs(t, session.dispatchMessage(MsgLogon, []byte{0xC7}), io.EOF)
	require.Equal(t, float64(1), testutil.ToFloat64(bag.MessagesTotal.WithLabelValues("hello", "error")))
	require.Equal(t, float64(1), testutil.ToFloat64(bag.PackstreamDecodeErrors.WithLabelValues("wrong_type")))
}

func TestMalformedBoltMessagesPublishFailureAndDecodeReason(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   byte
		reason string
	}{
		{"hello", MsgHello, "wrong_type"},
		{"run", MsgRun, "wrong_type"},
		{"pull", MsgPull, "wrong_type"},
		{"discard", MsgDiscard, "wrong_type"},
		{"begin", MsgBegin, "wrong_type"},
		{"route", MsgRoute, "invalid_marker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			bag := observability.NewBoltMetrics(registry)
			server := New(DefaultConfig(), fakeQueryExecutor{})
			server.SetBoltMetrics(bag)
			session := &Session{
				server:        server,
				executor:      fakeQueryExecutor{},
				writer:        bufio.NewWriter(io.Discard),
				version:       0x0500,
				helloReceived: tc.kind != MsgHello,
				authenticated: tc.kind != MsgHello,
			}
			require.NoError(t, session.dispatchMessage(tc.kind, []byte{0xC7}))
			require.Equal(t, float64(1), testutil.ToFloat64(bag.MessagesTotal.WithLabelValues(tc.name, "error")))
			require.Zero(t, testutil.ToFloat64(bag.MessagesTotal.WithLabelValues(tc.name, "success")))
			require.Equal(t, float64(1), testutil.ToFloat64(bag.PackstreamDecodeErrors.WithLabelValues(tc.reason)))
		})
	}
}
