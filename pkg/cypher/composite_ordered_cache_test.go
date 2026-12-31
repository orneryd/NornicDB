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
