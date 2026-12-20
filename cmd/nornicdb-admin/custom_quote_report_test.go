package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAdminCLIExportImportCustomQuote(t *testing.T) {
	for _, quote := range []string{"'", "«"} {
		t.Run(quote, func(t *testing.T) {
			t.Setenv("NORNICDB_ENCRYPTION_MODE", "encrypted")
			t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", capacityTestPassword)
			sourceDir := filepath.Join(t.TempDir(), "source")
			db := openCapacityDatabase(t, sourceDir)
			value := "it's, \"quoted\"\nagain «yes»"
			_, err := db.ExecuteCypher(t.Context(), "CREATE (:Quote {text:$text})", map[string]any{"text": value})
			require.NoError(t, err)
			require.NoError(t, db.Close())

			exportDir := filepath.Join(t.TempDir(), "csv")
			require.NoError(t, runCapacityAdminCommand(t, sourceDir,
				"database", "export", "neo4j-csv", "nornic", "--to-path", exportDir, "--quote", quote))
			csv, err := os.ReadFile(filepath.Join(exportDir, "nodes.csv"))
			require.NoError(t, err)
			require.Contains(t, string(csv), strings.Repeat(quote, 2), "custom quote must be emitted")

			importDir := filepath.Join(t.TempDir(), "imported")
			require.NoError(t, runCapacityAdminCommand(t, importDir,
				"database", "import", "full", "nornic", "--from-path", exportDir, "--quote", quote))
			imported := openCapacityDatabase(t, importDir)
			t.Cleanup(func() { require.NoError(t, imported.Close()) })
			result, err := imported.ExecuteCypher(t.Context(), "MATCH (n:Quote) RETURN n.text", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{value}}, result.Rows)
		})
	}
}
