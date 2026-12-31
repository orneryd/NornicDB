package cypher

import (
	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/stretchr/testify/require"
)

// BenchmarkCompositeOrderedPageScale builds one full group and measures its
// warm LIMIT 1 with the result cache disabled. Run the two populations
// serially. The cold read count includes the narrow key reads and one body.
func BenchmarkCompositeOrderedPageScale(b *testing.B) {
	for _, population := range []int{16000, 240000} {
		b.Run(fmt.Sprint(population), func(b *testing.B) {
			fixture := newSeedFixture(b, "CREATE INDEX jobs_due FOR (j:Job) ON (j.kind, j.state, j.due)")
			ctx := b.Context()
			for start := 1; start <= population; start += 4000 {
				fixture.run(b, fmt.Sprintf("UNWIND range(%d, %d) AS i CREATE (:Job {key:i, kind:'k1', state:'waiting', due:i})",
					start, min(start+3999, population)))
			}
			query := "MATCH (j:Job) WHERE j.kind = 'k1' AND j.state = 'waiting' AND j.due >= $cut RETURN j.key ORDER BY j.due LIMIT 1"
			cut := int64(population / 2)
			params := map[string]any{"cut": cut}
			read := func() int64 {
				counts := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
				result, err := fixture.exec.Execute(queryprofile.WithObserver(ctx, counts), query, params)
				require.NoError(b, err)
				require.Equal(b, [][]any{{cut}}, result.Rows)
				return counts.sought()
			}
			start := time.Now()
			coldReads := read()
			cold := time.Since(start)
			require.Equal(b, int64(population)+1, coldReads)
			for b.Loop() {
				require.Equal(b, int64(1), read())
			}
			b.ReportMetric(float64(coldReads), "cold-reads")
			b.ReportMetric(float64(cold.Microseconds())/1000, "cold-ms")
			b.ReportMetric(1, "warm-reads/op")
		})
	}
}
