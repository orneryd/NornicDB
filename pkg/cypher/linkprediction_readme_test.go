package cypher

import (
	"os"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestLinkPredictionReadmeExamples executes the printed queries through the
// public Cypher path so comment, parameter, YIELD and RETURN syntax cannot
// silently drift away from the documented examples.
func TestLinkPredictionReadmeExamples(t *testing.T) {
	readme, err := os.ReadFile("../linkpredict/README.md")
	require.NoError(t, err)
	const opening = "```cypher\n"
	start := strings.Index(string(readme), opening)
	require.NotEqual(t, -1, start)
	section := string(readme[start+len(opening):])
	end := strings.Index(section, "\n```")
	require.NotEqual(t, -1, end)
	section = section[:end]

	var examples []string
	var current []string
	for _, line := range strings.Split(section, "\n") {
		if strings.HasPrefix(line, "// ") {
			current = append(current, line)
			continue
		}
		if len(current) == 0 && !strings.HasPrefix(line, "CALL ") {
			continue
		}
		if strings.TrimSpace(line) == "" {
			continue
		}
		current = append(current, line)
		if strings.HasPrefix(line, "RETURN ") {
			examples = append(examples, strings.Join(current, "\n"))
			current = nil
		}
	}
	require.Empty(t, current, "every printed example must end in RETURN")
	require.Len(t, examples, 6)

	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "readme")
	setupTestGraph(t, engine)
	executor := NewStorageExecutor(engine)
	for _, query := range examples {
		_, err := executor.Execute(t.Context(), query, map[string]any{"sourceNodeId": "alice"})
		require.NoError(t, err, "printed query: %s", query)
	}
}
