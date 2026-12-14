package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestUnbalancedSubqueryOpener(t *testing.T) {
	for _, parser := range []string{config.ParserTypeNornic, config.ParserTypeANTLR} {
		t.Run(parser, func(t *testing.T) {
			defer config.SetParserType(config.GetParserType())
			config.SetParserType(parser)
			exec := NewStorageExecutor(newTestMemoryEngine(t))
			for _, query := range []string{
				") {}", "MATCH (n) CALL (n)) { RETURN 1 AS y } RETURN y",
				"CREATE (n:Person)) {name: 'a'}", "RETURN 1) {}",
				"MATCH (n) WHERE n.x = 1) {}", "CALL db.labels()) {}",
				"RETURN (1)) {}", "MATCH (n)) {}", "MATCH (n)) RETURN n",
			} {
				t.Run(query, func(t *testing.T) {
					_, err := exec.Execute(t.Context(), query, nil)
					require.Error(t, err)
				})
			}
			result, err := exec.Execute(t.Context(), "MATCH (n) CALL (n) { RETURN 1 AS y } RETURN y", nil)
			require.NoError(t, err)
			require.Empty(t, result.Rows)
		})
	}
}
