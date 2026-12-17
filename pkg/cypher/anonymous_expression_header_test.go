package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestAnonymousExpressionSourceHeaders(t *testing.T) {
	for _, parser := range []struct {
		name string
		set  func() func()
	}{{"nornic", config.WithNornicParser}, {"antlr", config.WithANTLRParser}} {
		t.Run(parser.name, func(t *testing.T) {
			t.Cleanup(parser.set())
			e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "headers"))
			for _, tc := range []struct {
				query string
				want  []string
			}{
				{"RETURN '\\u0061'", []string{"'\\u0061'"}},
				{"RETURN ('\\u0061'), 1 AS `\\u0062`", []string{"('\\u0061')", "b"}},
				{"WITH 1 AS `\\u0062` RETURN `\\u0062`, ('\\u0061')", []string{"b", "('\\u0061')"}},
				{"RETURN '\\u0061' UNION ALL RETURN '\\u0061'", []string{"'\\u0061'"}},
			} {
				t.Run(tc.query, func(t *testing.T) {
					cols, err := e.StatementResultColumns(tc.query, RawSource)
					require.NoError(t, err)
					require.Equal(t, tc.want, cols)
					require.Equal(t, tc.want, e.StatementColumns(tc.query))
					contextCols, err := e.StatementResultColumnsContext(t.Context(), tc.query, RawSource)
					require.NoError(t, err)
					require.Equal(t, tc.want, contextCols)
					res, err := e.Execute(t.Context(), tc.query, nil)
					require.NoError(t, err)
					require.Equal(t, tc.want, res.Columns)
				})
			}
		})
	}
}
