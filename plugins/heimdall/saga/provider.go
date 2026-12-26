package saga

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/orneryd/nornicdb/pkg/heimdall"
)

// Provider is both Heimdall's inference backend and its authorized action plugin.
type Provider interface {
	heimdall.HeimdallPlugin
	heimdall.Generator
	heimdall.GeneratorWithTools
}

// NewProvider constructs the configured SAGA instance using the host's router.
func NewProvider(ctx context.Context, cfg heimdall.Config, router heimdall.DatabaseRouter) (Provider, error) {
	model := strings.TrimSpace(cfg.Model)
	if model != "" && !filepath.IsAbs(model) {
		dir := cfg.ModelsDir
		if dir == "" {
			dir = strings.TrimSpace(os.Getenv("NORNICDB_MODELS_DIR"))
		}
		if dir != "" {
			model = filepath.Join(dir, model)
		}
	}
	options, err := ReadOptions(os.Getenv("NORNICDB_HEIMDALL_SAGA_CONFIG"), model, router)
	if err != nil {
		return nil, err
	}
	provider, err := New(ctx, options)
	if err != nil {
		return nil, err
	}
	return provider, nil
}
