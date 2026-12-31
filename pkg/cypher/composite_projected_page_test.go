package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompositeProjectedPageRetainsOnlyWindow(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX job_due FOR (j:Job) ON (j.kind, j.state, j.due)",
		"UNWIND range(1, 50) AS i CREATE (:Job {key:i, kind:'k1', state:'waiting', due:i, payload:'unselected'})",
		"CREATE (:Job {key:51, kind:'k1', state:'waiting'}), (:Job {key:52, kind:'k1', state:'complete', due:1})",
	)
	exec := fixture.exec
	ctx := t.Context()
	for _, test := range []struct {
		query string
		rows  [][]interface{}
	}{
		{"MATCH (j:Job) WHERE j.kind = 'k1' AND j.state = 'waiting' AND j.due > 30 RETURN j.key ORDER BY j.due, j.key LIMIT 1", [][]interface{}{{int64(31)}}},
		{"MATCH (j:Job {kind:'k1'}) WHERE j.state = 'waiting' RETURN j.key ORDER BY j.due DESC, j.key LIMIT 1", [][]interface{}{{int64(51)}}},
		{"MATCH (j:Job) WHERE j.kind = 'k1' AND j.state = 'waiting' RETURN j.key ORDER BY j.due DESC, j.key SKIP 2 LIMIT 1", [][]interface{}{{int64(49)}}},
	} {
		t.Run(test.query, func(t *testing.T) {
			fixture.engine.reads.Store(0)
			result, err := exec.Execute(ctx, test.query, nil)
			require.NoError(t, err)
			require.Equal(t, test.rows, result.Rows)
			require.True(t, exec.LastHotPathTrace().OuterIndexTopK, "use the bounded ordered collector")
			require.Equal(t, int64(51), fixture.engine.reads.Load(), "consider the whole prefix before selecting a page")
		})
	}
}

func TestCompositePageFailureMatchesUnboundedRead(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX job_due FOR (j:Job) ON (j.kind, j.due)",
		"UNWIND range(1, 4) AS i CREATE (:Job {key:i, kind:'k1', due:i})",
	)
	ctx := t.Context()
	base := "MATCH (j:Job) WHERE j.kind = 'k1' RETURN j.key ORDER BY j.due"
	warm, err := fixture.exec.Execute(ctx, base+" LIMIT 1", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, warm.Rows)

	failing := "MATCH (j:Job) WHERE j.kind = 'k1' AND 10 / (j.due - 1) > 0 RETURN j.key ORDER BY j.due"
	_, plain := fixture.exec.Execute(ctx, failing, nil)
	require.Error(t, plain)
	for _, window := range []string{" LIMIT 1", ", j.key LIMIT 1"} {
		_, err := fixture.exec.Execute(ctx, failing+window, nil)
		require.EqualError(t, err, plain.Error(), window)
	}
}
