package server

import (
	"context"
	"fmt"
	"os"
	"plugin"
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
	var provider saga.Provider
	manager, err := heimdall.NewManagerWithProvider(cfg, func(heimdall.Config) (heimdall.Generator, error) {
		var err error
		provider, err = openSagaProvider(ctx, cfg, router)
		return provider, err
	})
	return manager, provider, err
}

func openSagaProvider(ctx context.Context, cfg heimdall.Config, router heimdall.DatabaseRouter) (saga.Provider, error) {
	path := strings.TrimSpace(os.Getenv("NORNICDB_HEIMDALL_SAGA_PLUGIN"))
	if path == "" {
		return saga.NewProvider(ctx, cfg, router)
	}
	library, err := plugin.Open(path)
	if err != nil {
		return nil, fmt.Errorf("load SAGA provider (host and plugin must have matching Go build settings): %w", err)
	}
	symbol, err := library.Lookup("NewProvider")
	if err != nil {
		return nil, fmt.Errorf("load SAGA provider entry point: %w", err)
	}
	factory, ok := symbol.(func(context.Context, heimdall.Config, heimdall.DatabaseRouter) (saga.Provider, error))
	if !ok {
		return nil, fmt.Errorf("load SAGA provider: incompatible NewProvider signature")
	}
	return factory(ctx, cfg, router)
}
