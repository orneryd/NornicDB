package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	nornicConfig "github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
)

func sagaTokenBudget(features *nornicConfig.FeatureFlagsConfig) *nornicConfig.FeatureFlagsConfig {
	budget := *features
	context := features.HeimdallContextSize
	if context <= 0 {
		context = saga.MaxContextTokens
	}
	context = min(context, saga.MaxContextTokens)
	if requested := features.HeimdallMaxContextTokens; requested > 0 {
		context = min(context, requested)
	}
	budget.HeimdallContextSize, budget.HeimdallMaxContextTokens = context, context
	if budget.HeimdallMaxTokens <= 0 || budget.HeimdallMaxTokens >= context {
		budget.HeimdallMaxTokens = max(1, context/4)
	}
	input := max(1, context-budget.HeimdallMaxTokens)
	system := max(1, input/2)
	user := max(1, input-system)
	if budget.HeimdallMaxSystemTokens <= 0 || budget.HeimdallMaxSystemTokens > system {
		budget.HeimdallMaxSystemTokens = system
	}
	if budget.HeimdallMaxUserTokens <= 0 || budget.HeimdallMaxUserTokens > user {
		budget.HeimdallMaxUserTokens = user
	}
	return &budget
}

func newSagaManager(ctx context.Context, cfg heimdall.Config, router heimdall.DatabaseRouter) (*heimdall.Manager, heimdall.HeimdallPlugin, error) {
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
	var plugin *saga.Plugin
	manager, err := heimdall.NewManagerWithProvider(cfg, func(heimdall.Config) (heimdall.Generator, error) {
		o, err := saga.ReadOptions(os.Getenv("NORNICDB_HEIMDALL_SAGA_CONFIG"), model, router)
		if err != nil {
			return nil, err
		}
		plugin, err = saga.New(ctx, o)
		if err != nil {
			return nil, err
		}
		return plugin, nil
	})
	if err != nil || plugin == nil {
		return manager, nil, err
	}
	return manager, plugin, nil
}
