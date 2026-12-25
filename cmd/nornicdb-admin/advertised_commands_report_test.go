package main

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestAdminHelpDoesNotAdvertiseUnavailableCommands(t *testing.T) {
	root := newTestAdminRoot(nil)
	var database *cobra.Command
	for _, command := range root.Commands() {
		require.NotEqual(t, "server", command.Name(), "server status is unavailable and must not appear in help")
		if command.Name() == "database" {
			database = command
		}
	}
	require.NotNil(t, database)
	for _, command := range database.Commands() {
		require.NotEqual(t, "info", command.Name(), "database info is unavailable and must not appear in help")
	}
}
