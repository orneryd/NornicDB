package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestCompositeWhereSeed(t *testing.T) {
	ctx := t.Context()
	fixture := newSeedFixture(t,
		"CREATE INDEX job_due FOR (j:Job) ON (j.kind, j.state, j.due)",
		"UNWIND range(1, 99) AS i CREATE (:Job {key: i, kind: 'other', state: 'waiting', due: i})",
		"CREATE (:Job {key: 101, kind: 'k1', state: 'waiting', due: 8}), (:Job {key: 102, kind: 'k1', state: 'waiting'}), (:Job {key: 103, kind: 'k1', state: 'complete', due: 3}), (:Job {key: 104, kind: 'k1', state: 'waiting', due: 1, skipped: true}), (:Job {key: 105, kind: 'k1', state: 'waiting', due: 3})",
	)
	exec := fixture.exec
	params := map[string]interface{}{"kind": "k1", "state": "waiting", "due": int64(3)}
	for _, test := range []struct {
		name  string
		query string
		rows  [][]interface{}
		reads int64
	}{
		{"where prefix", "MATCH (j:Job) WHERE j.kind = $kind AND $state = j.state AND j.skipped IS NULL RETURN j.key ORDER BY j.due", [][]interface{}{{int64(105)}, {int64(101)}, {int64(102)}}, 4},
		{"split prefix", "MATCH (j:Job {kind: $kind}) WHERE j.state = $state AND j.skipped IS NULL RETURN j.key ORDER BY j.due", [][]interface{}{{int64(105)}, {int64(101)}, {int64(102)}}, 4},
		{"split full", "MATCH (j:Job {state: $state}) WHERE j.kind = $kind AND j.due = $due RETURN j.key", [][]interface{}{{int64(105)}}, 1},
		{"miss", "MATCH (j:Job) WHERE j.kind = $kind AND j.state = 'unknown' RETURN j.key", nil, 0},
		{"numeric key and residual", "MATCH (j:Job) WHERE j.kind = $kind AND j.state = $state AND j.due = 3.0 AND j.key = 105 RETURN j.key", [][]interface{}{{int64(105)}}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			planResult, err := exec.Execute(ctx, "EXPLAIN "+test.query, params)
			require.NoError(t, err)
			require.NotNil(t, planOperatorOfType(executionPlanFromResult(t, planResult).Root, "NodeIndexSeek"))
			fixture.engine.reads.Store(0)
			result, err := exec.Execute(ctx, test.query, params)
			require.NoError(t, err)
			require.Equal(t, test.reads, fixture.engine.reads.Load(), "only hydrate the composite posting")
			if len(test.rows) == 0 {
				require.Empty(t, result.Rows)
			} else {
				require.Equal(t, test.rows, result.Rows)
			}
		})
	}
}

func TestCompositeWhereSeedDeclinesRetiredIndex(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX job_state FOR (j:Job) ON (j.kind, j.state)",
		"CREATE (:Job {key: 1, kind: 'k1', state: 'waiting'})",
	)
	exec := fixture.exec
	ctx := t.Context()
	pattern := nodePatternInfo{variable: "j", labels: []string{"Job"}}
	prepared := nodeSeekPlanFor(ctx, "j.kind = 'k1' AND j.state = 'waiting'", "j")
	seek, planned, err := exec.planPatternPropertySeek(ctx, pattern, exec.storage, prepared)
	require.NoError(t, err)
	require.True(t, planned)
	require.NoError(t, exec.storage.GetSchema().DropIndex("job_state"))
	_, answered, err := exec.resolvePatternPropertySeek(ctx, &seek)
	require.NoError(t, err)
	require.False(t, answered, "a retired posting must not answer an empty population")
	result, err := exec.Execute(ctx, "MATCH (j:Job) WHERE j.kind = 'k1' AND j.state = 'waiting' RETURN j.key", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
}

func TestCompositeWhereSeedRespectsPropertyVisibility(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	ctx := t.Context()
	for _, statement := range []string{
		"CREATE INDEX item_values FOR (n:Item) ON (n.v, n.secret)",
		"CREATE (:Item {k: 1, v: 'visible', secret: 'hidden'})",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	const query = "MATCH (n:Item) WHERE n.v = 'visible' AND n.secret = 'hidden' RETURN n.k"
	unrestricted, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, unrestricted.Rows)

	restricted := auth.WithFineGrainedRequest(ctx, limitedItemReader(t))
	plan, err := exec.Execute(restricted, "EXPLAIN "+query, nil)
	require.NoError(t, err)
	require.Nil(t, planOperatorOfType(executionPlanFromResult(t, plan).Root, "NodeIndexSeek"))
	result, err := exec.Execute(restricted, query, nil)
	require.NoError(t, err)
	require.Empty(t, result.Rows)
}
