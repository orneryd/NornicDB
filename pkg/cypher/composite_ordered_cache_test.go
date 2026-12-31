package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/stretchr/testify/require"
)

func TestCompositeOrderedCacheReadsWarmWindowAfterWrite(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX job_due FOR (j:Job) ON (j.kind, j.state, j.due)",
		"UNWIND range(1, 500) AS i CREATE (:Job {key:i, kind:'k1', state:'waiting', due:i})",
		"CREATE (:Job {key:501, kind:'k1', state:'waiting'})",
	)
	ctx := t.Context()
	query := "MATCH (j:Job {kind:'k1'}) WHERE j.state='waiting' AND j.due >= $cut RETURN j.key ORDER BY j.due LIMIT 1"
	read := func(key int64) int64 {
		reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := fixture.exec.Execute(queryprofile.WithObserver(ctx, reads), query, map[string]interface{}{"cut": int64(300)})
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{key}}, result.Rows)
		return reads.sought()
	}

	cold := read(300)
	require.Equal(t, int64(1), read(300), "warm LIMIT 1 reads one node")
	require.Equal(t, int64(502), cold, "cold build reads each leading member's key, then reads one result")
	fixture.run(t, "MATCH (j:Job {key:500}) SET j.due = 300, j.key = -1",
		"MATCH (j:Job {key:300}) DELETE j")
	require.Equal(t, int64(1), read(-1), "a same-prefix move and delete retain the warm group")
	fixture.run(t, "MATCH (j:Job {key:-1}) SET j.state = 'done'",
		"CREATE (:Job {key:502, kind:'k1', state:'waiting', due:300})")
	require.Equal(t, int64(1), read(502), "prefix moves and inserts retain the warm group")
}

func TestCompositeOrderedCacheMatchesLabelSort(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX job_due FOR (j:Job) ON (j.kind, j.state, j.due)",
		"UNWIND range(1, 9) AS i CREATE (:Job {kind:'k1', state:'waiting', due:i, allowed:i <> 2})",
		"CREATE (:Job {kind:'k1', state:'waiting'})",
		"CREATE (:Job {kind:'k1', state:'waiting', due:4})",
	)
	ctx := t.Context()
	for _, test := range []struct {
		condition, order, window string
		want                     any
		warmReads                int64
	}{
		{"", "DESC", "LIMIT 1", nil, 1},
		{" AND j.due > 1 AND j.due <= 4", "DESC", "SKIP 2 LIMIT 1", int64(3), 3},
		{" AND j.due >= 2 AND j.allowed <> false", "ASC", "LIMIT 1", int64(3), 2},
	} {
		query := "MATCH (j:Job {kind:'k1'}) WHERE j.state='waiting'" + test.condition +
			" RETURN j.due ORDER BY j.due " + test.order + " " + test.window
		t.Run(query, func(t *testing.T) {
			cold, err := fixture.exec.Execute(ctx, query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{test.want}}, cold.Rows)
			counts := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
			warm, err := fixture.exec.Execute(queryprofile.WithObserver(ctx, counts), query, nil)
			require.NoError(t, err)
			require.Equal(t, cold.Rows, warm.Rows)
			require.Equal(t, test.warmReads, counts.sought())

			fixture.run(t, "DROP INDEX job_due")
			scanned, err := fixture.exec.Execute(ctx, query, nil)
			require.NoError(t, err)
			require.Equal(t, cold.Rows, scanned.Rows)
			fixture.run(t, "CREATE INDEX job_due FOR (j:Job) ON (j.kind, j.state, j.due)")
		})
	}
}

func TestCompositeOrderedCacheKeepsOpenTransactionView(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX job_due FOR (j:Job) ON (j.kind, j.due)",
		"UNWIND range(1, 20) AS i CREATE (:Job {key:i, kind:'k1', due:i})",
	)
	ctx := t.Context()
	query := "MATCH (j:Job) WHERE j.kind = 'k1' RETURN j.key ORDER BY j.due LIMIT 1"
	check := func(expected int64) int64 {
		t.Helper()
		counts := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := fixture.exec.Execute(queryprofile.WithObserver(ctx, counts), query, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{expected}}, result.Rows)
		return counts.sought()
	}
	require.Equal(t, int64(21), check(1))
	fixture.run(t, "BEGIN", "MATCH (j:Job {key: 20}) SET j.due = 0")
	t.Cleanup(func() { _, _ = fixture.exec.Execute(ctx, "ROLLBACK", nil) })
	require.Greater(t, check(20), int64(1), "the transaction keeps its own writes")
	fixture.run(t, "ROLLBACK")
	require.Equal(t, int64(1), check(1), "rollback leaves the committed group warm")
}
