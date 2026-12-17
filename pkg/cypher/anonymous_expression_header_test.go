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
			// The cache holds accepted syntax. Only the raw public views
			// should restore escapes, even when both spellings share a program.
			const decoded = "RETURN 'a'"
			for _, q := range []string{"RETURN '\u0061'", decoded, "RETURN '\u0061'"} {
				res, err := e.Execute(t.Context(), q, nil)
				require.NoError(t, err)
				require.Equal(t, []string{q[len("RETURN "):]}, res.Columns)
				require.Equal(t, [][]any{{"a"}}, res.Rows)
				require.Equal(t, res.Columns, e.StatementColumns(q))
				require.Equal(t, []string{"'a'"}, knownResultColumns(e.CachedResultColumns(t.Context(), decoded, nil)))
			}
			for _, tc := range []struct {
				query string
				want  []string
			}{
				{"RETURN '\\u0061'", []string{"'\\u0061'"}},
				{"RETURN ('\\u0061'), 1 AS `\\u0062`", []string{"('\\u0061')", "b"}},
				{"WITH 1 AS `a b` RETURN `a b`, ('\u0061') AS `x y`", []string{"a b", "x y"}},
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
