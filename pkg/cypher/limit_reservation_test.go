package cypher

import (
	"math"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func limitReservationStore(t *testing.T) *StorageExecutor {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, statement := range []string{
		"CREATE INDEX FOR (n:L) ON (n.p)", "CREATE INDEX FOR ()-[r:R]-() ON (r.p)", "CREATE CONSTRAINT FOR (n:U) REQUIRE n.id IS UNIQUE",
		"UNWIND range(1, 20) AS i CREATE (:L:U {p: i, id: i, key: 'k' + toString(i)})-[:R {p: i}]->(:M {p: i})",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return exec
}

// A LIMIT or SKIP is an upper bound. However large it is, a statement returns
// the rows that a LIMIT above their number returns, and reserves nothing for the
// rest: 1<<62 places are refused by the runtime at once, 10^13 take all memory.
func TestLargeLimitAndSkipReturnWhatThereIs(t *testing.T) {
	statements := []string{
		"MATCH (n) RETURN n LIMIT $m", "MATCH (n) RETURN n.key LIMIT $m", "MATCH (n:L) RETURN n LIMIT $m", "MATCH (n:L) RETURN n.key LIMIT $m", "MATCH (n:Nothing) RETURN n LIMIT $m",
		"MATCH (n:L) WHERE n.p > 5 RETURN n LIMIT $m", "MATCH (n:L) WHERE n.p = 5 RETURN n LIMIT $m", "MATCH (n:L) WHERE n.p IN [1, 2] RETURN n LIMIT $m", "MATCH (n:L {p: 5}) RETURN n LIMIT $m", "MATCH (n:L) WHERE n.p IS NOT NULL RETURN n.key LIMIT $m",
		"MATCH (n:L) WHERE n.key = 'k1' RETURN n LIMIT $m", "MATCH (n:L) WHERE n.key STARTS WITH 'k' RETURN n.key LIMIT $m", "MATCH (n:L) WHERE n.key CONTAINS 'k' RETURN n.key LIMIT $m", "MATCH (n:L:U) RETURN n LIMIT $m", "MATCH (n:L|M) RETURN n LIMIT $m",
		"MATCH (n:L) RETURN n.key ORDER BY n.p LIMIT $m", "MATCH (n:L) RETURN n.key ORDER BY n.p DESC LIMIT $m", "MATCH (n:L) RETURN n.p ORDER BY n.p LIMIT $m", "MATCH (n:L) WHERE n.p > 5 RETURN n.key ORDER BY n.p LIMIT $m", "MATCH (n:L) WHERE n.p > 5 RETURN n.key ORDER BY n.p DESC LIMIT $m",
		"MATCH (n:L) WHERE n.p > 5 AND n.key STARTS WITH 'k' RETURN n ORDER BY n.p LIMIT $m", "MATCH (n:L) RETURN n.key ORDER BY n.p, n.key LIMIT $m", "MATCH (n:L) RETURN n.key ORDER BY n.key LIMIT $m", "MATCH (n:L) RETURN n.key ORDER BY toUpper(n.key) LIMIT $m", "MATCH (n) RETURN n ORDER BY n.p, n.key LIMIT $m", "MATCH (n:U) RETURN n.id ORDER BY n.id LIMIT $m",
		"MATCH (n:L) RETURN n.key SKIP 3 LIMIT $m", "MATCH (n:L) RETURN n.key ORDER BY n.p SKIP 3 LIMIT $m", "MATCH (n:L) RETURN n.key SKIP $m", "MATCH (n:L) RETURN n.key SKIP $m LIMIT 5", "MATCH (n) RETURN n SKIP $m LIMIT 5", "MATCH (n:L) RETURN n.key SKIP $m LIMIT $m", "MATCH (n:L) RETURN n.key ORDER BY n.p SKIP $m LIMIT 5", "MATCH (n:L) RETURN n.key ORDER BY n.key SKIP $m LIMIT 5", "MATCH (n:L)-[r:R]->(x) RETURN x.p SKIP $m LIMIT 5", "UNWIND range(1, 9) AS i RETURN i SKIP $m LIMIT 5",
		"MATCH (n:L) RETURN DISTINCT n.p AS p ORDER BY p LIMIT $m", "MATCH (n:L) RETURN DISTINCT n.p AS p LIMIT $m", "MATCH (n:L) RETURN n.p % 7 AS g, count(*) AS c ORDER BY c, g LIMIT $m",
		"MATCH (n:L) WITH n ORDER BY n.p LIMIT $m RETURN count(n)", "MATCH (n:L) WITH n ORDER BY n.p DESC LIMIT $m RETURN n.key", "MATCH (n:L) WITH n LIMIT $m RETURN count(n)", "MATCH (n:L) WITH n SKIP 3 LIMIT $m RETURN count(n)", "MATCH (n:L) WITH n.p AS p ORDER BY p SKIP 3 LIMIT $m WHERE p > 5 RETURN p", "MATCH (n:L) WITH n ORDER BY n.p LIMIT $m MATCH (n)-[:R]->(m) RETURN count(m)", "MATCH (n:L) WITH n LIMIT $m SET n.z = 1", "MATCH (n:L) WITH n ORDER BY n.p LIMIT $m SET n.z = 1",
		"MATCH (n:L)-[r:R]->(x) RETURN x.p LIMIT $m", "MATCH (n:L)-[r:R]->(x) RETURN x.p ORDER BY x.p LIMIT $m", "MATCH (n:L)-[r:R]->(x) RETURN x.p ORDER BY n.p LIMIT $m", "MATCH (n:L)-[r:R]->(x) RETURN x.p SKIP 3 LIMIT $m", "MATCH ()-[r:R]->() RETURN r.p LIMIT $m", "MATCH ()-[r:R]->() RETURN r.p ORDER BY r.p LIMIT $m", "MATCH ()-[r:R]->() WHERE r.p > 3 RETURN r.p LIMIT $m", "MATCH p = (n:L)-[*1..2]->(x) RETURN p LIMIT $m", "MATCH (a:L), (b:M) RETURN a.p, b.p LIMIT $m",
		"OPTIONAL MATCH (n:L) RETURN n.key LIMIT $m", "OPTIONAL MATCH (n:L) RETURN n.key ORDER BY n.p LIMIT $m", "UNWIND [1] AS x RETURN size(COLLECT { MATCH (n:L) RETURN n.key ORDER BY n.p LIMIT $m }) AS c", "UNWIND [1] AS x RETURN size(COLLECT { MATCH (n:L) RETURN n.key LIMIT $m }) AS c", "UNWIND [1] AS x CALL (x) { MATCH (n:L) RETURN n ORDER BY n.p LIMIT $m } RETURN count(n)", "CALL { MATCH (n:L) RETURN n LIMIT $m } RETURN count(n)",
		"UNWIND range(1, 9) AS i RETURN i LIMIT $m", "UNWIND range(1, 9) AS i RETURN i ORDER BY i LIMIT $m", "MATCH (n:L) RETURN n.key AS key LIMIT $m UNION MATCH (n:M) RETURN n.p AS key LIMIT $m", "MATCH (n:L) RETURN n.key AS k LIMIT $m UNION ALL MATCH (n:M) RETURN n.p AS k LIMIT $m", "CALL db.labels() YIELD label RETURN label ORDER BY label LIMIT $m", "SHOW INDEXES YIELD name ORDER BY name LIMIT 9223372036854775807",
	}
	for _, parser := range []struct {
		name string
		use  func() func()
	}{{"ordinary", config.WithNornicParser}, {"ANTLR", config.WithANTLRParser}} {
		t.Run(parser.name, func(t *testing.T) {
			defer parser.use()()
			exec := limitReservationStore(t)
			for _, explicit := range []bool{false, true} {
				for _, statement := range statements {
					run := func(m int64) *ExecuteResult {
						if explicit {
							_, err := exec.Execute(t.Context(), "BEGIN", nil)
							require.NoError(t, err)
							defer func() { _, _ = exec.Execute(t.Context(), "ROLLBACK", nil) }()
						}
						result, err := exec.Execute(t.Context(), statement, map[string]interface{}{"m": m})
						require.NoError(t, err, "%s with %d", statement, m)
						return result
					}
					want := run(1000)
					for _, m := range []int64{math.MaxInt64, 1 << 62, 1e13, 1e12} {
						got := run(m)
						require.Equal(t, want.Columns, got.Columns, "%s with %d", statement, m)
						if strings.Contains(statement, "ORDER BY") {
							require.Equal(t, want.Rows, got.Rows, "%s with %d, explicit transaction %t", statement, m, explicit)
						} else {
							require.ElementsMatch(t, want.Rows, got.Rows, "%s with %d, explicit transaction %t", statement, m, explicit)
						}
					}
				}
			}
		})
	}
}

// LIMIT 10^9 allocates what LIMIT 1,000 does when the rows are the same.
func TestLargeLimitAllocatesWhatItsRowsNeed(t *testing.T) {
	exec := limitReservationStore(t)
	for _, statement := range []string{"MATCH (n:L) RETURN n.key LIMIT $m", "MATCH (n) RETURN n LIMIT $m", "MATCH (n:L) RETURN n.key ORDER BY n.p LIMIT $m", "MATCH (n:L) WHERE n.p > 5 RETURN n.key ORDER BY n.p DESC LIMIT $m", "MATCH (n:L) RETURN n.key SKIP 3 LIMIT $m"} {
		allocated := func(limit int64) uint64 {
			least := uint64(math.MaxUint64)
			for range 6 {
				_, err := exec.Execute(t.Context(), "BEGIN", nil) // no result comes from a cache
				require.NoError(t, err)
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				_, err = exec.Execute(t.Context(), statement, map[string]interface{}{"m": limit})
				runtime.ReadMemStats(&after)
				require.NoError(t, err)
				least = min(least, after.TotalAlloc-before.TotalAlloc)
				_, err = exec.Execute(t.Context(), "ROLLBACK", nil)
				require.NoError(t, err)
			}
			return least
		}
		small, large := allocated(1000), allocated(1_000_000_000)
		t.Logf("%s: %d and %d bytes", statement, small, large)
		require.LessOrEqual(t, large, small+512, statement)
	}
}
