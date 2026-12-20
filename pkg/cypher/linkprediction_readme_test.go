package cypher

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestLinkPredictionReadmeExamples executes the printed queries through the
// public Cypher path so comment, parameter, YIELD and RETURN syntax cannot
// silently drift away from the documented examples.
func TestLinkPredictionReadmeExamples(t *testing.T) {
	readme, err := os.ReadFile("../linkpredict/README.md")
	require.NoError(t, err)
	content := strings.ReplaceAll(string(readme), "\r\n", "\n")
	const opening = "```cypher\n"
	start := strings.Index(content, opening)
	require.NotEqual(t, -1, start)
	section := content[start+len(opening):]
	end := strings.Index(section, "\n```")
	require.NotEqual(t, -1, end)
	section = section[:end]

	examples := strings.Split(strings.TrimSpace(section), "\n\n")
	require.Len(t, examples, 6)

	executor, engine := newTestExecutor(t, "readme")
	setupTestGraph(t, engine)
	for _, query := range examples {
		_, err := executor.Execute(t.Context(), query, map[string]any{"sourceNodeId": "alice"})
		require.NoError(t, err, "printed query: %s", query)
	}
}
