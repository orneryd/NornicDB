package cypher

// NornicDB #1682: a whole-node scan that carries an equality filter tells the
// engine which properties that filter reads
// (storage.StreamNodesOptions.PropertyFilterProjection), so the engine can
// reject a non-matching node before it decodes the rest of the body. A
// projected scan already reads what the filter needs, so it carries no hint.

import (
	"context"
	"sort"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// filterHintScan is one node stream a statement ran: the projection the scan
// carried and the properties it named for its equality filter.
type filterHintScan struct {
	projection       []string
	filterProjection []string
}

// filterHintProbeEngine records the node streams a statement runs.
type filterHintProbeEngine struct {
	*storage.MemoryEngine
	mu    sync.Mutex
	scans []filterHintScan
}

func (e *filterHintProbeEngine) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, fn func(*storage.Node) error) error {
	e.mu.Lock()
	e.scans = append(e.scans, filterHintScan{
		projection:       append([]string(nil), opts.Projection...),
		filterProjection: sortedFilterHintNames(opts.PropertyFilterProjection),
	})
	e.mu.Unlock()
	return e.MemoryEngine.StreamNodesWithOptions(ctx, opts, fn)
}

func (e *filterHintProbeEngine) take() []filterHintScan {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := e.scans
	e.scans = nil
	return out
}

func sortedFilterHintNames(names []string) []string {
	if names == nil {
		return nil
	}
	out := append([]string(nil), names...)
	sort.Strings(out)
	return out
}

func TestFilterProjectionHintIsSentOnlyForWholeNodeScans(t *testing.T) {
	probe := &filterHintProbeEngine{MemoryEngine: newTestMemoryEngine(t)}
	exec := NewStorageExecutor(storage.NewNamespacedEngine(probe, "h1682"))
	ctx := context.Background()
	_, err := exec.Execute(ctx, `CREATE (:Code {id: 'c1', name: 'one'}), ({id: 'c1', name: 'unlabeled'}), ({id: 'c2', name: 'two'})`, nil)
	require.NoError(t, err)
	probe.take()

	// A label-less MATCH row is the whole node, so the scan is told which
	// properties its equality filter reads.
	nodes, err := exec.collectNodesWithStreamingProjection(ctx, nil, nil, "a", "a.id = 'c1'", rowBound{}, nil)
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	scans := probe.take()
	require.Len(t, scans, 1)
	require.Nil(t, scans[0].projection, "the row is the whole node")
	require.Equal(t, []string{"id"}, scans[0].filterProjection)
	for _, node := range nodes {
		require.Equal(t, "c1", node.Properties["id"])
		require.NotEmpty(t, node.Properties["name"], "a kept row carries the properties the filter never read")
	}

	// The projection already names the filter's property: no hint, and the row
	// is still the projection.
	nodes, err = exec.collectNodesWithStreamingProjection(ctx, nil, nil, "a", "a.id = 'c1'", rowBound{}, []string{"name"})
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	scans = probe.take()
	require.Len(t, scans, 1)
	require.Equal(t, []string{"id", "name"}, scans[0].projection)
	require.Empty(t, scans[0].filterProjection, "a projected scan already reads what the filter tests")
	for _, node := range nodes {
		require.Equal(t, "c1", node.Properties["id"])
		require.NotEmpty(t, node.Properties["name"])
	}
}

func TestLabelWhereProjectsPredicateBeforeHydratingWrites(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "filter1452"))
	ctx := t.Context()
	_, err := exec.Execute(ctx, "CREATE (:Job {state: 'awaiting', rank: 2, body: 'keep'}), (:Job {state: 'awaiting', rank: 0}), (:Job {state: 'done', rank: 3})", nil)
	require.NoError(t, err)

	query := "MATCH (n:Job) WHERE n.state CONTAINS $text AND n.rank > $rank SET n.claimed = true RETURN n.rank"
	params := map[string]interface{}{"text": "wait", "rank": int64(1)}
	reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
	result, err := exec.Execute(queryprofile.WithObserver(ctx, reads), query, params)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(2)}}, result.Rows)
	require.Equal(t, int64(3), reads.scanned(), "predicate reads are counted even when the scan rejects two candidates")
	check, err := exec.Execute(ctx, "MATCH (n:Job) WHERE n.claimed = true RETURN n.rank, n.body", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(2), "keep"}}, check.Rows)
}

func TestFilteredCandidateDelivery(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		name := "label"
		if indexed {
			name = "range"
		}
		t.Run(name, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "filtered"), QueryCachePolicy{})
			ctx := t.Context()
			if indexed {
				_, err := exec.Execute(ctx, "CREATE INDEX item_v FOR (n:Item) ON (n.v)", nil)
				require.NoError(t, err)
			}
			_, err := exec.Execute(ctx, "CREATE (:Item {v:1, body:'first'}), (:Item {v:2,body:'needle'}), (:Item {v:3,body:'third'}), (:Other {v:4,body:'unrelated'})", nil)
			require.NoError(t, err)
			for _, pred := range []string{"n.body CONTAINS 'eed'", "n.body STARTS WITH 'nee'", "n.body =~ 'nee.*'", "n.v = $v"} {
				t.Run(pred, func(t *testing.T) {
					where := pred
					if indexed {
						where = "n.v > 0 AND " + pred
					}
					reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
					result, err := exec.Execute(queryprofile.WithObserver(ctx, reads), "MATCH (n:Item) WHERE "+where+" RETURN n.v", map[string]any{"v": int64(2)})
					require.NoError(t, err)
					require.Equal(t, [][]any{{int64(2)}}, result.Rows)
					if indexed {
						counter := reads.Access(ctx, queryprofile.KindNodeByIDSeek, "")
						rows, _ := counter.Values()
						if pred == "n.v = $v" {
							require.GreaterOrEqual(t, rows, int64(1), "an equality seek may narrow the range")
							require.LessOrEqual(t, rows, int64(3))
						} else {
							require.Equal(t, int64(3), rows, "all three index candidates are examined")
						}
					} else {
						require.Equal(t, int64(3), reads.scanned(), "filtered reads count all three label candidates and exclude the unrelated label")
					}
					count, err := exec.Execute(ctx, "MATCH (n:Item) WHERE "+where+" RETURN count(n)", map[string]any{"v": int64(2)})
					require.NoError(t, err)
					require.Equal(t, [][]any{{int64(1)}}, count.Rows)
				})
			}
			changed, err := exec.Execute(ctx, "MATCH (n:Item) WHERE n.v > 0 AND n.body CONTAINS 'eed' SET n.saw=true RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}}, changed.Rows)
			all, err := exec.Execute(ctx, "MATCH (n:Item) RETURN n.v, n.body, n.saw ORDER BY n.v", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1), "first", nil}, {int64(2), "needle", true}, {int64(3), "third", nil}}, all.Rows)
		})
	}
}

func TestFilteredCandidateProfileRetainsManualVisibility(t *testing.T) {
	ctx := t.Context()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "filter")
	for _, node := range []*storage.Node{
		{ID: "keep", Labels: []string{"Item"}, Properties: map[string]any{"body": "needle", "key": "keep"}},
		{ID: "miss", Labels: []string{"Item"}, Properties: map[string]any{"body": "different"}},
		{ID: "hidden", Labels: []string{"Item"}, Properties: map[string]any{"body": "suppressed"}},
	} {
		_, err := store.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, store.SetManualSuppression(ctx, storage.StoredEntityNodeKind, "hidden", true))
	exec := NewStorageExecutor(store)
	result, err := exec.Execute(ctx, "PROFILE MATCH (n:Item) WHERE n.body CONTAINS 'needle' RETURN n.key", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"keep"}}, result.Rows)
	scan := planOperatorOfType(executionPlanFromResult(t, result).Root, profileKindNodeByLabelScan)
	require.NotNil(t, scan)
	require.EqualValues(t, 2, scan.DBHits, "the suppressed node must not affect PROFILE")
}

func TestFilteredLabelLeavesVolatilePredicateToRows(t *testing.T) {
	var calls int64
	withPluginFunctions(t, map[string]any{"inspection.value": func() int64 { calls++; return calls }})
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "once"), QueryCachePolicy{})
	_, err := exec.Execute(t.Context(), "UNWIND range(1, 30) AS i CREATE (:Item {v:i})", nil)
	require.NoError(t, err)
	for _, query := range []string{
		"MATCH (n:Item) WHERE n.v > 0 AND inspection.value() > 0 RETURN count(n)",
		"MATCH (n:Item) WHERE n.v >= inspection.value() * 0 RETURN count(n)",
	} {
		calls = 0
		require.EqualValues(t, 30, chainedVolatileCount(t, exec, query))
		require.EqualValues(t, 30, calls)
	}
}
