//go:build ignore

// Build this file with go build -buildmode=plugin using the host's build settings.
package main

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
)

// NewProvider is the entry point the Heimdall host uses to supply its database router.
func NewProvider(ctx context.Context, cfg heimdall.Config, router heimdall.DatabaseRouter) (saga.Provider, error) {
	return saga.NewProvider(ctx, cfg, router)
}
