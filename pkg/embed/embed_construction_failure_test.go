package embed

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func requireNilEmbedderInterface(t *testing.T, embedder Embedder) {
	t.Helper()
	// A failed construction must return a nil Embedder interface. An interface
	// holding a nil concrete pointer is non-nil here (and testify's Nil helper
	// treats both as nil), so check the interface value directly.
	if embedder != nil {
		t.Fatalf("NewEmbedder returned a non-nil Embedder (%T) with an error", embedder)
	}
}

// N152-940: constructors that return a nil concrete pointer together with an
// error must surface as a nil Embedder interface, so callers do not record,
// health-check, or release a model that was never constructed.
func TestNewEmbedderFailureReturnsNilInterface(t *testing.T) {
	t.Run("nil config", func(t *testing.T) {
		embedder, err := NewEmbedder(context.Background(), nil)
		if err == nil {
			t.Fatal("expected error for nil config")
		}
		requireNilEmbedderInterface(t, embedder)
	})

	t.Run("local model file missing", func(t *testing.T) {
		embedder, err := NewEmbedder(context.Background(), &Config{
			Provider:       "local",
			ModelsDir:      t.TempDir(),
			Model:          "missing-model",
			Dimensions:     1024,
			WarmupInterval: -1,
		})
		if err == nil {
			t.Fatal("expected error for missing local model file")
		}
		requireNilEmbedderInterface(t, embedder)
	})

	t.Run("local construction canceled", func(t *testing.T) {
		modelsDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(modelsDir, "probe.gguf"), []byte("not a model"), 0o600); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		embedder, err := NewEmbedder(ctx, &Config{
			Provider:       "local",
			ModelsDir:      modelsDir,
			Model:          "probe",
			Dimensions:     1024,
			WarmupInterval: -1,
		})
		if err == nil {
			t.Fatal("expected error for canceled local construction")
		}
		requireNilEmbedderInterface(t, embedder)
	})

	t.Run("voyage without API key", func(t *testing.T) {
		embedder, err := NewEmbedder(context.Background(), &Config{
			Provider:   "voyage",
			Dimensions: 4,
			Timeout:    time.Second,
		})
		if err == nil {
			t.Fatal("expected error for voyage without API key")
		}
		requireNilEmbedderInterface(t, embedder)
	})

	t.Run("openai without API key", func(t *testing.T) {
		embedder, err := NewEmbedder(context.Background(), &Config{Provider: "openai"})
		if err == nil {
			t.Fatal("expected error for openai without API key")
		}
		requireNilEmbedderInterface(t, embedder)
	})

	t.Run("unknown provider", func(t *testing.T) {
		embedder, err := NewEmbedder(context.Background(), &Config{Provider: "unknown"})
		if err == nil {
			t.Fatal("expected error for unknown provider")
		}
		requireNilEmbedderInterface(t, embedder)
	})
}
