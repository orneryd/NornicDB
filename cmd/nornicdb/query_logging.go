package main

import (
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/spf13/cobra"
)

// resolveBoltQueryLogging applies the explicit CLI choice before either
// supported configuration setting. The legacy flag/environment value is kept
// as a separate way to enable the same Bolt query log.
func resolveBoltQueryLogging(cmd *cobra.Command, cfg *config.Config, flagValue bool) bool {
	if cmd.Flags().Changed("log-queries") {
		return flagValue
	}
	return flagValue || cfg.Logging.QueryLogEnabled
}
