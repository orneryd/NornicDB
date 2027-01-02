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

// The same rows must be counted by the forced label scan. PROFILE also
// exposes why the exact index shortcut did not apply.
func TestIndexedCountProfilesFallbackReasons(t *testing.T) {
	exec := NewStorageExecutor(newTestServerLikeNamespacedStore(t), QueryCachePolicy{MaxEntries: 0})
	ctx := t.Context()
	for _, statement := range []string{
		"CREATE INDEX job_state FOR (j:Job) ON (j.state)",
		"CREATE (:Job {state: 1}), (:Job {state: 1.0}), (:Job {state: date('2026-12-31')}), (:Job {state: point({x:1,y:2})}), (:Job {state: [1,2]}), (:Job {state: 'waiting'}), (:Job)",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}

	for _, tc := range []struct {
		value string
		total int64
	}{
		{"1", 2}, {"date('2026-12-31')", 1}, {"point({x:1,y:2})", 1}, {"[1,2]", 1},
	} {
		t.Run(tc.value, func(t *testing.T) {
			match := "MATCH (j:Job)"
			predicate := " WHERE j.state = " + tc.value + " RETURN count(*) AS total"
			requireIndexedCountFallback(t, ctx, exec, match+predicate,
				match+" WITH j LIMIT 100"+predicate, "unsupported index value type", tc.total)
		})
	}
}

func requireIndexedCountFallback(t *testing.T, ctx context.Context, exec *StorageExecutor, statement, scan, reason string, total int64) {
	t.Helper()
	baseline, err := exec.Execute(ctx, scan, nil)
	require.NoError(t, err)
	result, err := exec.Execute(ctx, "PROFILE "+statement, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{total}}, result.Rows)
	require.Equal(t, baseline.Rows, result.Rows)
	decline := planOperatorOfType(executionPlanFromResult(t, result).Root, queryprofile.KindIndexedNodeCountDeclined)
	require.NotNil(t, decline)
	require.Equal(t, reason, decline.Description)
	require.Zero(t, decline.DBHits)
}

func TestIndexedCountDoesNotBypassVisibilityOrOwnWrites(t *testing.T) {
	store := newTestBadgerNamespacedStore(t).(*storage.NamespacedEngine)
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	ctx := t.Context()
	const statement = "MATCH (n:Item) WHERE n.secret = 'hidden' RETURN count(*) AS total"
	const scan = "MATCH (n:Item) WITH n LIMIT 100 WHERE n.secret = 'hidden' RETURN count(*) AS total"

	for _, statement := range []string{
		"CREATE INDEX item_secret FOR (n:Item) ON (n.secret)",
		"CREATE (:Item {secret:'hidden'}), (:Item {secret:'visible'})",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	t.Run("restricted property", func(t *testing.T) {
		restricted := auth.WithFineGrainedRequest(t.Context(), limitedItemReader(t))
		requireIndexedCountFallback(t, restricted, exec, statement, scan, "fine-grained access control", 0)
	})
	t.Run("own writes", func(t *testing.T) {
		tx := WithTransactionControl(t.Context())
		_, err := exec.Execute(tx, "BEGIN", nil)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, _ = exec.Execute(WithTransactionControl(context.Background()), "ROLLBACK", nil)
		})
		_, err = exec.Execute(tx, "CREATE (:Item {secret:'hidden'})", nil)
		require.NoError(t, err)
		requireIndexedCountFallback(t, tx, exec, statement, scan, "storage view cannot certify postings", 2)
	})
	t.Run("manual suppression", func(t *testing.T) {
		nodes, err := store.GetNodesByLabel(ctx, "Item")
		require.NoError(t, err)
		for _, node := range nodes {
			if node.Properties["secret"] == "hidden" {
				require.NoError(t, store.SetManualSuppression(ctx, storage.StoredEntityNodeKind, string(node.ID), true))
			}
		}
		requireIndexedCountFallback(t, t.Context(), exec, statement, scan, "storage visibility filter", 0)
	})
}

func TestIndexedCountFallsBackOnBufferedOrIncompletePostings(t *testing.T) {
	const statement = "MATCH (n:Item {v:'same'}) RETURN count(*) AS total"
	const scan = "MATCH (n:Item) WITH n LIMIT 100 WHERE n.v = 'same' RETURN count(*) AS total"
	for _, buffered := range []bool{false, true} {
		name := "incomplete"
		if buffered {
			name = "write-behind"
		}
		t.Run(name, func(t *testing.T) {
			engine, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
				DataDir: t.TempDir(), WriteBehind: buffered, WriteBehindInterval: time.Hour,
			}))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			store := storage.NewNamespacedEngine(engine, "test")
			exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
			_, err = exec.Execute(t.Context(), "CREATE INDEX item_v FOR (n:Item) ON (n.v)", nil)
			require.NoError(t, err)
			_, err = store.CreateNode(t.Context(), &storage.Node{ID: "one", Labels: []string{"Item"}, Properties: map[string]any{"v": "same"}})
			require.NoError(t, err)
			reason := "write-behind overlay"
			if !buffered {
				require.NoError(t, store.GetSchema().PropertyIndexDelete("Item", "v", store.PrefixNodeID("one"), "same"))
				reason = "value postings incomplete"
			}
			requireIndexedCountFallback(t, t.Context(), exec, statement, scan, reason, 1)
		})
	}
}
