package cypher

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// indexOrderExpressions are values of every type a property can hold, many of
// them close to each other: texts that look like numbers, numbers no float64
// holds, one instant with several offsets.
func indexOrderExpressions(random *rand.Rand, only string) string {
	n := random.Intn(24)
	kinds := map[string]string{
		"text":           []string{"'2'", "'10'", "'9'", "'15a'", "'007'", "'1e3'", "'inf'", "'nan'", "'-5'", "'-10'", "'1.50'", "'abc'", "''"}[random.Intn(13)],
		"numeric text":   fmt.Sprintf("'%d'", n*7),
		"integer":        fmt.Sprint(n - 12),
		"float":          fmt.Sprintf("%d.5", n),
		"large integer":  fmt.Sprint(int64(1)<<53 + int64(n)),
		"NaN":            "0.0/0.0",
		"boolean":        fmt.Sprint(n%2 == 0),
		"date":           fmt.Sprintf("date('19%02d-01-%02d')", 60+n, 1+n),
		"datetime":       fmt.Sprintf("datetime('2026-01-01T%02d:00:00%s')", n%4+8, []string{"Z", "+01:00", "-03:00"}[n%3]),
		"local datetime": fmt.Sprintf("localdatetime('2026-01-%02dT10:00:00')", 1+n),
		"time":           fmt.Sprintf("time('%02d:00:00%s')", n%4+8, []string{"Z", "+01:00", "-03:00"}[n%3]),
		"local time":     fmt.Sprintf("localtime('%02d:30:00')", n),
		"point":          fmt.Sprintf("point({x: %d, y: %d})", n%3, n),
		"duration":       fmt.Sprintf("duration({days: %d})", n),
		"list":           fmt.Sprintf("[%d, 1]", n),
	}
	if only == "" {
		orderable := []string{"text", "numeric text", "integer", "float", "large integer", "NaN", "boolean", "date", "datetime", "local datetime", "time", "local time"}
		only = orderable[random.Intn(len(orderable))]
	}
	return kinds[only]
}

// TestIndexedOrderAndRangesMatchAScan asks the same statements of the same
// values with and without an index on the property: ORDER BY with a page in
// both directions, and ranges between texts and between numbers.
func TestIndexedOrderAndRangesMatchAScan(t *testing.T) {
	for _, extra := range []string{"", "point", "duration", "list"} {
		t.Run("with "+extra, func(t *testing.T) {
			random := rand.New(rand.NewSource(1077))
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
			run := func(query string) [][]interface{} {
				t.Helper()
				result, err := exec.Execute(t.Context(), query, nil)
				require.NoError(t, err, query)
				return result.Rows
			}
			run("CREATE INDEX indexed_v FOR (n:Indexed) ON (n.v)")
			for i := range 300 {
				value := indexOrderExpressions(random, "")
				if extra != "" && i%60 == 0 {
					value = indexOrderExpressions(random, extra)
				}
				run(fmt.Sprintf("CREATE (:Indexed {k: %d, v: %s}), (:Plain {k: %d, v: %s})", i, value, i, value))
			}
			compare := func(query string) {
				t.Helper()
				want := run(fmt.Sprintf(query, "Plain"))
				require.Equal(t, want, run(fmt.Sprintf(query, "Indexed")), query)
			}
			for _, direction := range []string{"", " DESC"} {
				for _, limit := range []int{1, 7, 50, 299, 400} {
					compare(fmt.Sprintf("MATCH (n:%%s) WHERE n.v IS NOT NULL RETURN n.k ORDER BY n.v%s, n.k LIMIT %d", direction, limit))
				}
			}
			for range 60 {
				low, high := indexOrderExpressions(random, "numeric text"), indexOrderExpressions(random, "text")
				if random.Intn(2) == 0 {
					low, high = indexOrderExpressions(random, "integer"), indexOrderExpressions(random, "float")
				}
				where := fmt.Sprintf("n.v %s %s", []string{">", ">=", "<", "<="}[random.Intn(4)], low)
				if random.Intn(2) == 0 {
					where = fmt.Sprintf("n.v >= %s AND n.v < %s", low, high)
				}
				compare("MATCH (n:%s) WHERE " + where + " RETURN n.k ORDER BY n.k")
				compare("MATCH (n:%s) WHERE " + where + " RETURN n.k ORDER BY n.v, n.k LIMIT 9")
				compare("MATCH (n:%s) WHERE " + where + " RETURN n.k ORDER BY n.v DESC, n.k LIMIT 9")
			}
		})
	}
}
