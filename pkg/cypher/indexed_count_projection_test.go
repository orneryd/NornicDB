package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type indexedCountReadProbe struct {
	*storage.MemoryEngine
	projected [][]string
}

func (p *indexedCountReadProbe) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	p.projected = append(p.projected, append([]string(nil), properties...))
	return p.MemoryEngine.GetNodeProjected(ctx, id, properties)
}

func TestIndexedCountReadsOnlyReductionProperties(t *testing.T) {
	probe := &indexedCountReadProbe{MemoryEngine: newTestMemoryEngine(t)}
	exec := NewStorageExecutor(storage.NewNamespacedEngine(probe, "count1386"))
	ctx := t.Context()
	for _, query := range []string{
		"CREATE INDEX job_state FOR (j:Job) ON (j.state)",
		"CREATE (:Job {state: 'waiting', ticket: 1, body: 'omit'}), (:Job {state: 'waiting', body: 'omit'}), (:Job {state: 'done', ticket: 2})",
	} {
		_, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err)
	}

	for _, test := range []struct {
		statement string
		count     int64
		fields    []string
	}{
		{"MATCH (j:Job {state: 'waiting'}) RETURN count(j.ticket) AS n", 1, []string{"state", "ticket"}},
		{"MATCH (j:Job) WHERE j.state IN ['waiting', 'waiting'] RETURN count(j.ticket) AS n", 1, []string{"state", "ticket"}},
	} {
		probe.projected = nil
		reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := exec.Execute(queryprofile.WithObserver(ctx, reads), test.statement, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{test.count}}, result.Rows)
		require.Len(t, probe.projected, 2, "%s: point reads = %d, scanned rows = %d, operators = %v", test.statement, reads.sought(), reads.scanned(), reads.counters)
		for _, fields := range probe.projected {
			require.ElementsMatch(t, test.fields, fields)
		}
	}
}

func TestIndexedCountCertifiesExactScalarPostings(t *testing.T) {
	exec := NewStorageExecutor(newTestServerLikeNamespacedStore(t))
	for _, query := range []string{
		"CREATE INDEX job_state FOR (j:Job) ON (j.state)",
		"CREATE (:Job {state: 'waiting', ticket: 1}), (:Job {state: 'waiting'}), (:Job {state: 'done'}), (:Job {state: 1}), (:Job {state: 1.0}), (:Job)",
	} {
		_, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
	}
	for _, test := range []struct {
		statement string
		count     int64
		certified bool
	}{
		{"MATCH (j:Job {state: 'waiting'}) RETURN count(*) AS n", 2, true},
		{"MATCH (j:Job) WHERE j.state = 'waiting' RETURN count(j.state) AS n", 2, true},
		{"MATCH (j:Job) WHERE j.state IN ['waiting', 'done', 'done', null] RETURN count(j) AS n", 3, true},
		{"MATCH (j:Job) WHERE j.state = 'missing' RETURN count(*) AS n", 0, true},
		{"MATCH (j:Job) WHERE j.state = 1 RETURN count(j) AS n", 2, false},
		{"MATCH (j:Job) WHERE j.state = 'waiting' RETURN count(j.ticket) AS n", 1, false},
	} {
		t.Run(test.statement, func(t *testing.T) {
			reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
			result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), test.statement, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{test.count}}, result.Rows)
			require.Equal(t, test.certified, reads.counters["NodeCountFromPropertyIndex"] != nil)
			if test.certified {
				require.Zero(t, reads.sought()+reads.scanned())
			}
		})
	}
}
