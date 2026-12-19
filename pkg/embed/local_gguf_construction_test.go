//go:build localllm

package embed

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/localllm"
)

// deterministicLocalModel stands in for the native llama.cpp model so these
// tests exercise construction, dimension validation, cancellation and release
// without a model file or downloaded libraries.
type deterministicLocalModel struct {
	dims   int
	closes atomic.Int32
}

func (m *deterministicLocalModel) Embed(context.Context, string) ([]float32, error) {
	return make([]float32, m.dims), nil
}

func (m *deterministicLocalModel) ChunkText(text string, _, _ int) ([]string, error) {
	return []string{text}, nil
}

func (m *deterministicLocalModel) Dimensions() int { return m.dims }

func (m *deterministicLocalModel) Close() error {
	m.closes.Add(1)
	return nil
}

func replaceLocalGGUFLoader(t *testing.T, load func(localllm.Options) (localGGUFModel, error)) {
	t.Helper()
	original := loadLocalGGUF
	loadLocalGGUF = load
	t.Cleanup(func() { loadLocalGGUF = original })
}

func writeLocalModelFile(t *testing.T, name string) string {
	t.Helper()
	modelsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(modelsDir, name+".gguf"), []byte("deterministic test fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	return modelsDir
}

func localTestConfig(modelsDir, model string, dimensions int) *Config {
	return &Config{
		Provider:       "local",
		ModelsDir:      modelsDir,
		Model:          model,
		Dimensions:     dimensions,
		WarmupInterval: -1,
	}
}

func awaitEmbedderResult(t *testing.T, result <-chan struct {
	embedder Embedder
	err      error
}) (Embedder, error) {
	t.Helper()
	select {
	case got := <-result:
		return got.embedder, got.err
	case <-time.After(5 * time.Second):
		t.Fatal("local model construction did not return")
		return nil, nil
	}
}

func TestLocalGGUFConstructionFailureReturnsNilInterface(t *testing.T) {
	t.Run("model file missing", func(t *testing.T) {
		var loaderCalled atomic.Int32
		replaceLocalGGUFLoader(t, func(localllm.Options) (localGGUFModel, error) {
			loaderCalled.Add(1)
			return &deterministicLocalModel{dims: 1024}, nil
		})
		embedder, err := NewEmbedder(context.Background(), localTestConfig(t.TempDir(), "bge-m3", 1024))
		if err == nil {
			t.Fatal("expected model not found error")
		}
		if !strings.Contains(err.Error(), "model not found: bge-m3") {
			t.Fatalf("error %q does not name the missing model", err)
		}
		requireNilEmbedderInterface(t, embedder)
		if loaderCalled.Load() != 0 {
			t.Fatal("native model loader ran for a missing model file")
		}
	})

	t.Run("model file unusable", func(t *testing.T) {
		modelsDir := writeLocalModelFile(t, "broken")
		loadErr := errors.New("invalid GGUF header")
		var loaderCalled atomic.Int32
		replaceLocalGGUFLoader(t, func(localllm.Options) (localGGUFModel, error) {
			loaderCalled.Add(1)
			return nil, loadErr
		})
		embedder, err := NewEmbedder(context.Background(), localTestConfig(modelsDir, "broken", 1024))
		if err == nil {
			t.Fatal("expected failed load error")
		}
		if !strings.Contains(err.Error(), "failed to load model") || !errors.Is(err, loadErr) {
			t.Fatalf("unexpected load error: %v", err)
		}
		requireNilEmbedderInterface(t, embedder)
		if loaderCalled.Load() != 1 {
			t.Fatalf("loader called %d times, want 1", loaderCalled.Load())
		}
	})

	t.Run("dimension mismatch", func(t *testing.T) {
		modelsDir := writeLocalModelFile(t, "probe")
		model := &deterministicLocalModel{dims: 384}
		replaceLocalGGUFLoader(t, func(localllm.Options) (localGGUFModel, error) {
			return model, nil
		})
		embedder, err := NewEmbedder(context.Background(), localTestConfig(modelsDir, "probe", 1024))
		if err == nil {
			t.Fatal("expected dimension mismatch error")
		}
		if !strings.Contains(err.Error(), "dimension mismatch: model has 384, config expects 1024") {
			t.Fatalf("unexpected dimension error: %v", err)
		}
		requireNilEmbedderInterface(t, embedder)
		if closes := model.closes.Load(); closes != 1 {
			t.Fatalf("mismatched model closed %d times, want 1", closes)
		}
	})

	t.Run("context canceled before load", func(t *testing.T) {
		modelsDir := writeLocalModelFile(t, "probe")
		var loaderCalled atomic.Int32
		replaceLocalGGUFLoader(t, func(localllm.Options) (localGGUFModel, error) {
			loaderCalled.Add(1)
			return &deterministicLocalModel{dims: 1024}, nil
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		embedder, err := NewEmbedder(ctx, localTestConfig(modelsDir, "probe", 1024))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
		requireNilEmbedderInterface(t, embedder)
		if loaderCalled.Load() != 0 {
			t.Fatal("native model loader ran after context cancellation")
		}
	})

	t.Run("context canceled while model loads", func(t *testing.T) {
		modelsDir := writeLocalModelFile(t, "probe")
		entered := make(chan struct{})
		finish := make(chan struct{})
		model := &deterministicLocalModel{dims: 1024}
		replaceLocalGGUFLoader(t, func(localllm.Options) (localGGUFModel, error) {
			close(entered)
			<-finish
			return model, nil
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan struct {
			embedder Embedder
			err      error
		}, 1)
		go func() {
			embedder, err := NewEmbedder(ctx, localTestConfig(modelsDir, "probe", 1024))
			result <- struct {
				embedder Embedder
				err      error
			}{embedder: embedder, err: err}
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("local model load did not start")
		}
		cancel()
		close(finish)
		embedder, err := awaitEmbedderResult(t, result)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
		requireNilEmbedderInterface(t, embedder)
		if closes := model.closes.Load(); closes != 1 {
			t.Fatalf("model loaded after cancellation closed %d times, want 1", closes)
		}
	})
}

func TestLocalGGUFConstructionSuccessAndClose(t *testing.T) {
	modelsDir := writeLocalModelFile(t, "probe")
	model := &deterministicLocalModel{dims: 384}
	replaceLocalGGUFLoader(t, func(localllm.Options) (localGGUFModel, error) {
		return model, nil
	})
	embedder, err := NewEmbedder(context.Background(), localTestConfig(modelsDir, "probe", 384))
	if err != nil {
		t.Fatalf("NewEmbedder error = %v", err)
	}
	if embedder == nil {
		t.Fatal("NewEmbedder returned nil embedder without an error")
	}
	if got := embedder.Dimensions(); got != 384 {
		t.Fatalf("Dimensions() = %d, want 384", got)
	}
	if got := embedder.Model(); got != "probe" {
		t.Fatalf("Model() = %q, want probe", got)
	}
	closer, ok := embedder.(interface{ Close() error })
	if !ok {
		t.Fatal("local embedder has no close method")
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if closes := model.closes.Load(); closes != 1 {
		t.Fatalf("model closed %d times, want 1", closes)
	}
}
