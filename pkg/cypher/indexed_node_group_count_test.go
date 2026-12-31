package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/stretchr/testify/require"
)

func TestIndexedGroupCountIncludesMissingValues(t *testing.T) {
	exec := NewStorageExecutor(newTestServerLikeNamespacedStore(t))
	for _, query := range []string{
		"CREATE INDEX job_state FOR (j:Job) ON (j.state)",
		"CREATE (:Job {state: 'waiting'}), (:Job {state: 'waiting'}), (:Job {state: true}), (:Job), (:Other {state: 'waiting'})",
	} {
		_, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
	}

	query := "MATCH (j:Job) RETURN j.state AS state, count(j) AS n"
	reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
	result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), query, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, [][]interface{}{{"waiting", int64(2)}, {true, int64(1)}, {nil, int64(1)}}, result.Rows)
	require.NotNil(t, reads.counters["NodeGroupsFromPropertyIndex"])
	require.Zero(t, reads.sought()+reads.scanned())

	_, err = exec.Execute(t.Context(), "CREATE (:Job {state: 1})", nil)
	require.NoError(t, err)
	reads = &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
	result, err = exec.Execute(queryprofile.WithObserver(t.Context(), reads), query, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, [][]interface{}{{"waiting", int64(2)}, {true, int64(1)}, {nil, int64(1)}, {int64(1), int64(1)}}, result.Rows)
	require.Nil(t, reads.counters["NodeGroupsFromPropertyIndex"])
}
