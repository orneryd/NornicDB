package main

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestResolveBoltQueryLogging(t *testing.T) {
	for _, tc := range []struct {
		name   string
		file   bool
		legacy bool
		cli    string
		want   bool
	}{
		{name: "default"},
		{name: "file setting", file: true, want: true},
		{name: "legacy flag environment", legacy: true, want: true},
		{name: "explicit CLI off wins", file: true, cli: "false"},
		{name: "explicit CLI on wins", cli: "true", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().Bool("log-queries", tc.legacy, "")
			value := tc.legacy
			if tc.cli != "" {
				require.NoError(t, cmd.Flags().Set("log-queries", tc.cli))
				var err error
				value, err = cmd.Flags().GetBool("log-queries")
				require.NoError(t, err)
			}
			cfg := config.LoadDefaults()
			cfg.Logging.QueryLogEnabled = tc.file
			require.Equal(t, tc.want, resolveBoltQueryLogging(cmd, cfg, value))
		})
	}
	t.Run("documented environment", func(t *testing.T) {
		t.Setenv("NORNICDB_QUERY_LOG_ENABLED", "true")
		cmd := &cobra.Command{}
		cmd.Flags().Bool("log-queries", false, "")
		require.True(t, resolveBoltQueryLogging(cmd, config.LoadFromEnv(), false))
	})
}
