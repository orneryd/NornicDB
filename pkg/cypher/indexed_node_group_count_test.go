package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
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

func TestIndexedGroupCountFallbackParity(t *testing.T) {
	const query = "MATCH (n:Item) RETURN n.secret AS value, count(*) AS total"
	const scan = "MATCH (n:Item) WITH n LIMIT 100 RETURN n.secret AS value, count(*) AS total"
	for _, tc := range []struct {
		name   string
		reason string
		want   [][]any
	}{
		{"unsupported", "unsupported index value type", [][]any{{"hidden", int64(1)}, {int64(1), int64(2)}, {nil, int64(1)}}},
		{"restricted", "fine-grained access control", [][]any{{nil, int64(2)}}},
		{"own writes", "storage view cannot certify postings", [][]any{{"hidden", int64(2)}, {nil, int64(1)}}},
		{"buffered", "write-behind overlay", [][]any{{"hidden", int64(1)}, {nil, int64(1)}}},
		{"incomplete", "property index retired or incomplete", [][]any{{"hidden", int64(1)}, {nil, int64(1)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
				DataDir: t.TempDir(), WriteBehind: tc.name == "buffered", WriteBehindInterval: time.Hour,
			}))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			store := storage.NewNamespacedEngine(engine, "test")
			exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
			ctx := t.Context()
			_, err = exec.Execute(ctx, "CREATE INDEX item_secret FOR (n:Item) ON (n.secret)", nil)
			require.NoError(t, err)
			for _, item := range []*storage.Node{
				{ID: "with", Labels: []string{"Item"}, Properties: map[string]any{"secret": "hidden"}},
				{ID: "without", Labels: []string{"Item"}},
			} {
				_, err := store.CreateNode(ctx, item)
				require.NoError(t, err)
			}
			switch tc.name {
			case "unsupported":
				_, err := exec.Execute(ctx, "CREATE (:Item {secret:1}), (:Item {secret:1.0})", nil)
				require.NoError(t, err)
			case "restricted":
				ctx = auth.WithFineGrainedRequest(ctx, limitedItemReader(t))
			case "own writes":
				ctx = WithTransactionControl(ctx)
				_, err = exec.Execute(ctx, "BEGIN", nil)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, _ = exec.Execute(WithTransactionControl(context.Background()), "ROLLBACK", nil)
				})
				_, err = exec.Execute(ctx, "CREATE (:Item {secret:'hidden'})", nil)
				require.NoError(t, err)
			case "incomplete":
				require.NoError(t, store.GetSchema().PropertyIndexDelete("Item", "secret", store.PrefixNodeID("with"), "hidden"))
			}
			baseline, err := exec.Execute(ctx, scan, nil)
			require.NoError(t, err)
			result, err := exec.Execute(ctx, "PROFILE "+query, nil)
			require.NoError(t, err)
			if tc.name == "unsupported" {
				// The grouping key keeps the first encountered numeric value.
				// Numeric equality is independent of that representative.
				for _, row := range result.Rows {
					if row[0] == float64(1) {
						row[0] = int64(1)
					}
				}
				for _, row := range baseline.Rows {
					if row[0] == float64(1) {
						row[0] = int64(1)
					}
				}
			}
			require.ElementsMatch(t, tc.want, result.Rows)
			require.ElementsMatch(t, baseline.Rows, result.Rows)
			decline := planOperatorOfType(executionPlanFromResult(t, result).Root, queryprofile.KindIndexedNodeCountDeclined)
			require.NotNil(t, decline)
			require.Equal(t, tc.reason, decline.Description)
			require.Zero(t, decline.DBHits)
		})
	}
}
