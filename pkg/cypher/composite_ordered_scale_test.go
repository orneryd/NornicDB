package cypher

import (
	"fmt"
	"sync"
	"sync/atomic"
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

// BenchmarkCompositeOrderedPageSteadyWriter reports how often the certified
// fast path gives way to the ordinary read while a peer moves the first key.
func BenchmarkCompositeOrderedPageSteadyWriter(b *testing.B) {
	fixture := newSeedFixture(b,
		"CREATE INDEX jobs_due FOR (j:Job) ON (j.kind, j.due)",
		"CREATE INDEX jobs_key FOR (j:Job) ON (j.key)",
		"UNWIND range(1, 1000) AS i CREATE (:Job {key:i, kind:'k1', due:i})",
	)
	ctx := b.Context()
	query := "MATCH (j:Job) WHERE j.kind='k1' RETURN j.key ORDER BY j.due LIMIT 1"
	read := func() int64 {
		counts := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := fixture.exec.Execute(queryprofile.WithObserver(ctx, counts), query, nil)
		require.NoError(b, err)
		require.Len(b, result.Rows, 1)
		require.Contains(b, []int64{1, 1000}, result.Rows[0][0])
		return counts.sought()
	}
	require.Equal(b, int64(1001), read())
	require.Equal(b, int64(1), read())

	peer := NewStorageExecutor(fixture.exec.storage, QueryCachePolicy{})
	started, stop, outcome := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	stopWriter := sync.OnceFunc(func() { close(stop) })
	defer stopWriter()
	var commits atomic.Int64
	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		next := int64(0)
		for {
			_, err := peer.Execute(ctx, "MATCH (j:Job {key:1000}) SET j.due = $due", map[string]any{"due": next})
			if err != nil {
				outcome <- err
				return
			}
			if commits.Add(1) == 1 {
				close(started)
			}
			next = 1000 - next
			select {
			case <-stop:
				outcome <- nil
				return
			case <-ticker.C:
			}
		}
	}()
	select {
	case err := <-outcome:
		require.FailNowf(b, "writer exited during setup", "%v", err)
	case <-started:
	case <-ctx.Done():
		b.Fatal(ctx.Err())
	}
	var fallbacks int
	for b.Loop() {
		if read() > 1 {
			fallbacks++
		}
	}
	stopWriter()
	require.NoError(b, <-outcome)
	b.ReportMetric(float64(fallbacks), "fallbacks")
	b.ReportMetric(100*float64(fallbacks)/float64(b.N), "fallback-percent")
	b.ReportMetric(float64(commits.Load()), "writer-commits")
}
