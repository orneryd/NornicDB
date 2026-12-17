package cypher

import (
	"context"
	"errors"
	"testing"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-310: percentileDisc(null, p) is null even when the row's percentile
// would be outside 0.0..1.0, because there is no value to aggregate and Neo4j
// never reads the percentile for a null value (5.26.30 reference: the
// reported query returns 9 rows of null). Non-null values still validate the
// percentile value, its type and its 0.0..1.0 range, and the compile-time
// literal checks keep their existing errors.
func TestN152310PercentileNullValue(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "n152_310"))
		ctx := context.Background()
		_, err := exec.Execute(ctx, `
			UNWIND range(0, 10) AS i
			CREATE (s:S)
			WITH s, i
			UNWIND range(0, i) AS j
			CREATE (s)-[:REL]->()
		`, nil)
		require.NoError(t, err)

		reportedQuery := func(projection string) string {
			return `
				MATCH (n:S)
				WITH n, size([(n)-->() | 1]) AS deg
				WHERE deg > 2
				WITH deg
				LIMIT 100
				RETURN ` + projection + `, deg
			`
		}
		requireNullOverDegrees := func(t *testing.T, projection, function string) {
			t.Helper()
			query := reportedQuery(projection)
			result, err := exec.Execute(ctx, query, nil)
			require.NoError(t, err, query)
			require.Len(t, result.Rows, 9, query)
			degrees := make([]interface{}, 0, len(result.Rows))
			for _, row := range result.Rows {
				require.Len(t, row, 2, query)
				require.Nil(t, row[0], "%s returned %v for deg %v, want null", function, row[0], row[1])
				degrees = append(degrees, row[1])
			}
			require.ElementsMatch(t, []interface{}{
				int64(3), int64(4), int64(5), int64(6), int64(7),
				int64(8), int64(9), int64(10), int64(11),
			}, degrees, query)
		}

		t.Run("reported percentileDisc null value with out-of-range row percentile", func(t *testing.T) {
			requireNullOverDegrees(t, "percentileDisc(null, deg)", "percentileDisc")
		})
		t.Run("reported percentileDisc null value with control percentile", func(t *testing.T) {
			requireNullOverDegrees(t, "percentileDisc(null, 0.5)", "percentileDisc")
		})
		t.Run("percentileDisc null value at percentile boundaries", func(t *testing.T) {
			requireNullOverDegrees(t, "percentileDisc(null, 0)", "percentileDisc")
			requireNullOverDegrees(t, "percentileDisc(null, 1)", "percentileDisc")
		})
		t.Run("percentileCont null value with out-of-range row percentile", func(t *testing.T) {
			requireNullOverDegrees(t, "percentileCont(null, deg)", "percentileCont")
		})

		t.Run("null values are skipped beside non-null values", func(t *testing.T) {
			result, err := exec.Execute(ctx, "UNWIND [null, null, 1, 2] AS x RETURN percentileDisc(x, 0.5), percentileCont(x, 0.5)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1), 1.5}}, result.Rows)
		})

		t.Run("non-null value still rejects out-of-range percentile", func(t *testing.T) {
			for _, percentile := range []float64{1.1, -0.1} {
				_, err := exec.Execute(ctx, "UNWIND [1, 2] AS x RETURN percentileDisc(x, $percentile)", map[string]interface{}{"percentile": percentile})
				require.Error(t, err, "percentile=%v", percentile)
				code, _ := nornicerrors.Neo4jStatus(err)
				require.Equal(t, "Neo.ClientError.Statement.ArgumentError", code, "percentile=%v", percentile)
				var semanticError *SemanticError
				require.True(t, errors.As(err, &semanticError), "percentile=%v", percentile)
				require.Equal(t, "NumberOutOfRange", semanticError.Detail, "percentile=%v", percentile)
			}
		})

		t.Run("non-null value keeps row-dependent out-of-range error", func(t *testing.T) {
			query := reportedQuery("percentileDisc(deg, deg)")
			_, err := exec.Execute(ctx, query, nil)
			require.Error(t, err, query)
			code, _ := nornicerrors.Neo4jStatus(err)
			require.Equal(t, "Neo.ClientError.Statement.ArgumentError", code, query)
			var semanticError *SemanticError
			require.True(t, errors.As(err, &semanticError), query)
			require.Equal(t, "NumberOutOfRange", semanticError.Detail, query)
		})

		t.Run("null percentile with non-null value stays TypeError", func(t *testing.T) {
			query := `WITH null AS p UNWIND [1, 2, 3] AS x RETURN percentileDisc(x, p)`
			_, err := exec.Execute(ctx, query, nil)
			require.Error(t, err, query)
			code, _ := nornicerrors.Neo4jStatus(err)
			require.Equal(t, "Neo.ClientError.Statement.TypeError", code, query)
		})

		t.Run("literal percentile checks stay SyntaxError", func(t *testing.T) {
			for _, query := range []string{
				`MATCH (n:Nothing) RETURN percentileDisc(n.x, 1.5) AS v`,
				`MATCH (n:Nothing) RETURN percentileCont(n.x, -0.1) AS v`,
				`UNWIND [null] AS x RETURN percentileDisc(x, 1.5) AS v`,
				`UNWIND [null] AS x RETURN percentileCont(x, null) AS v`,
			} {
				_, err := exec.Execute(ctx, query, nil)
				require.Error(t, err, query)
				code, _ := nornicerrors.Neo4jStatus(err)
				require.Equal(t, "Neo.ClientError.Statement.SyntaxError", code, query)
			}
		})
	})
}

func TestN152310FirstContributingRow(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		for _, fn := range []string{"percentileDisc", "percentileCont"} {
			for _, tail := range []string{" RETURN " + fn + "(x.v,x.p) AS p", " WITH " + fn + "(x.v,x.p) AS p RETURN p"} {
				q := "UNWIND [{v:null,p:3},{v:42,p:0.5}] AS x" + tail
				res, err := e.Execute(ctx, q, nil)
				require.NoError(t, err, q)
				require.Len(t, res.Rows, 1)
				require.EqualValues(t, 42, res.Rows[0][0], q)
				q = "UNWIND [{v:null,p:0.5},{v:42,p:3}] AS x" + tail
				_, err = e.Execute(ctx, q, nil)
				requireErrorStatus(t, err, "Neo.ClientError.Statement.ArgumentError", q)
			}
		}
	})
}
