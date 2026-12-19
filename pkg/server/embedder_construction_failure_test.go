package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/stretchr/testify/require"
)

var failedConstructionCloseCalls atomic.Int32

// typedNilConstructionEmbedder models a failed local model constructor whose
// nil concrete pointer is returned through the Embedder interface together
// with its error.
type typedNilConstructionEmbedder struct{}

func (*typedNilConstructionEmbedder) Embed(context.Context, string) ([]float32, error) {
	return nil, errors.New("typed-nil embedder must not be used")
}

func (*typedNilConstructionEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	return nil, errors.New("typed-nil embedder must not be used")
}

func (*typedNilConstructionEmbedder) ChunkText(string, int, int) ([]string, error) {
	return nil, errors.New("typed-nil embedder must not be used")
}

func (*typedNilConstructionEmbedder) Dimensions() int { return 0 }

func (*typedNilConstructionEmbedder) Model() string { return "" }

func (*typedNilConstructionEmbedder) Backend() string { return "cpu" }

func (e *typedNilConstructionEmbedder) Close() error {
	failedConstructionCloseCalls.Add(1)
	if e == nil {
		return errors.New("Close called on typed-nil embedder")
	}
	return nil
}

// N152-940: a failed construction (missing file, unusable file, mismatched
// dimensions) returns an error and no model. The retry loop must not own or
// release a typed-nil model, and it must stop cleanly when its context ends.
func TestInitEmbedderWithRetryConstructionFailureReleasesNothing(t *testing.T) {
	failedConstructionCloseCalls.Store(0)
	s, _ := setupTestServer(t)
	s.embedderRetryInitialBackoff = time.Hour
	s.embedderRetryMaxBackoff = time.Hour

	attempted := make(chan struct{}, 1)
	s.newEmbedder = func(context.Context, *embed.Config) (embed.Embedder, error) {
		select {
		case attempted <- struct{}{}:
		default:
		}
		var failed *typedNilConstructionEmbedder
		return failed, errors.New("dimension mismatch: model has 384, config expects 1024")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		s.initEmbedderWithRetry(ctx, &embed.Config{Provider: "local", Model: "probe", Dimensions: 1024}, 0, nil, s.db)
		close(done)
	}()
	select {
	case <-attempted:
	case <-time.After(5 * time.Second):
		t.Fatal("embedder construction was not attempted")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("embedder retry loop did not stop after cancellation")
	}

	require.Zero(t, failedConstructionCloseCalls.Load(), "a failed construction must not release a typed-nil embedder")
	require.Nil(t, s.db.GetCypherExecutor().GetEmbedder())
}

// A stop while the local model is loading cancels the construction context.
// The resulting typed-nil model with context.Canceled must end initialization
// without releasing it, without installing it, and without delaying Stop.
func TestEmbedderInitStopsWhileLocalModelLoadsWithoutReleasingTypedNil(t *testing.T) {
	failedConstructionCloseCalls.Store(0)
	s, _ := setupTestServer(t)
	s.embedderRetryInitialBackoff = time.Hour
	s.embedderRetryMaxBackoff = time.Hour

	entered := make(chan struct{})
	s.newEmbedder = func(ctx context.Context, _ *embed.Config) (embed.Embedder, error) {
		close(entered)
		<-ctx.Done()
		var loaded *typedNilConstructionEmbedder
		return loaded, ctx.Err()
	}
	s.startEmbedderInit(&embed.Config{Provider: "local", Model: "probe", Dimensions: 1024}, 0, nil, s.db)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("local model construction did not start")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.Stop(stopCtx))
	select {
	case <-s.embedderInit.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("embedder initialization outlived server stop")
	}
	require.Zero(t, failedConstructionCloseCalls.Load(), "canceling a construction must not release a typed-nil embedder")
	require.Nil(t, s.db.GetCypherExecutor().GetEmbedder())
}

// A taken HTTP port fails Server.Start, which begins shutdown and cancels the
// model construction. The bind error must be returned and shutdown must finish
// without releasing a typed-nil model or delaying the server's stop.
func TestServerStartBindFailureStopsLocalModelLoadWithoutReleasingTypedNil(t *testing.T) {
	failedConstructionCloseCalls.Store(0)
	s, _ := setupTestServerWithConfig(t, func(c *Config) {
		c.Address = "127.0.0.1"
		c.Port = 0
		c.MCPEnabled = false
	})
	s.embedderRetryInitialBackoff = time.Hour
	s.embedderRetryMaxBackoff = time.Hour

	entered := make(chan struct{})
	s.newEmbedder = func(ctx context.Context, _ *embed.Config) (embed.Embedder, error) {
		close(entered)
		<-ctx.Done()
		var loaded *typedNilConstructionEmbedder
		return loaded, ctx.Err()
	}
	s.startEmbedderInit(&embed.Config{Provider: "local", Model: "probe", Dimensions: 1024}, 0, nil, s.db)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("local model construction did not start")
	}

	s.listenNative = func(string, string) (net.Listener, error) {
		return nil, errors.New("listen tcp 127.0.0.1:0: bind: address already in use")
	}
	require.ErrorContains(t, s.Start(), "address already in use")
	select {
	case <-s.embedderInit.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("embedder initialization outlived failed server start")
	}
	require.Zero(t, failedConstructionCloseCalls.Load(), "failed start must not release a typed-nil embedder")
	require.Nil(t, s.db.GetCypherExecutor().GetEmbedder())

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.Stop(stopCtx)
	require.ErrorContains(t, s.WaitStopped(stopCtx), "address already in use")
}

// The real local constructor path (no native model file) reports its failure,
// retries, installs nothing, and stops cleanly when its context ends.
func TestInitEmbedderWithRetryRealLocalMissingModelStopsCleanly(t *testing.T) {
	s, _ := setupTestServer(t)
	s.embedderRetryInitialBackoff = time.Hour
	s.embedderRetryMaxBackoff = time.Hour
	warned := make(chan struct{})
	s.log = slog.New(fixtureowner.RawLogHandler((&failedHealthWarningHandler{warned: warned}).Handle))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		s.initEmbedderWithRetry(ctx, &embed.Config{
			Provider:       "local",
			ModelsDir:      t.TempDir(),
			Model:          "bge-m3",
			Dimensions:     1024,
			WarmupInterval: -1,
		}, 0, nil, s.db)
		close(done)
	}()
	select {
	case <-warned:
	case <-time.After(5 * time.Second):
		t.Fatal("missing local model failure was not reported")
	}
	require.Nil(t, s.db.GetCypherExecutor().GetEmbedder())
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("embedder retry loop did not stop after cancellation")
	}
	require.Nil(t, s.db.GetCypherExecutor().GetEmbedder())
}
