package cypher

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A store that lists the IDs of a label, but does not stream its nodes, can name a node
// that is hidden. LIMIT counts the nodes that are read, so that such an ID takes no place
// and is no error. storage.TracedEngine around a namespace is such a store.
func TestLimitCountsTheNodesThatAreRead(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for _, traced := range []bool{false, true} {
			t.Run(fmt.Sprintf("write-behind %t, traced %t", buffered, traced), func(t *testing.T) {
				base, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: buffered, WriteBehindInterval: time.Hour}))
				require.NoError(t, err)
				t.Cleanup(func() { _ = base.Close() })
				named := storage.NewNamespacedEngine(base, "work")
				store := func(ids ...string) {
					for _, id := range ids {
						_, err := named.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"M"}, Properties: map[string]any{"id": id}})
						require.NoError(t, err)
					}
				}
				store("a", "b", "c", "d", "e", "f")
				require.NoError(t, base.FlushWriteBehind(t.Context()))
				for _, id := range []string{"a", "b", "d"} {
					require.NoError(t, base.SetManualSuppression(t.Context(), storage.StoredEntityNodeKind, "work:"+id, true))
				}
				require.NoError(t, named.DeleteNode(t.Context(), "f"))
				store("g")
				var engine storage.Engine = named
				if traced {
					engine = storage.NewTracedEngine(named)
				}
				exec := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
				want := []string{"c", "e", "g"}
				for _, state := range []string{"as written", "flushed"} {
					if state == "flushed" {
						require.NoError(t, base.FlushWriteBehind(t.Context()))
					}
					for limit := 1; limit <= 9; limit++ {
						result, err := exec.Execute(t.Context(), fmt.Sprintf("MATCH (n:M) RETURN n.id LIMIT %d", limit), nil)
						require.NoError(t, err, "%s, LIMIT %d", state, limit)
						got := []string{}
						for _, row := range result.Rows {
							got = append(got, row[0].(string))
						}
						require.Equal(t, want[:min(limit, len(want))], got, "%s, LIMIT %d", state, limit)
					}
				}
			})
		}
	}
}

// movedLabelIDs lists the IDs of a label in another order each time, as after a write
// between two lists. listed is called after each list, before its nodes are read.
type movedLabelIDs struct {
	storage.Engine
	lists  [][]storage.NodeID
	listed func()
}

func (e *movedLabelIDs) ForEachNodeIDByLabel(_ context.Context, _ string, visit func(storage.NodeID) bool) error {
	ids := e.lists[0]
	if len(e.lists) > 1 {
		e.lists = e.lists[1:]
	}
	for _, id := range ids {
		if !visit(id) {
			break
		}
	}
	if e.listed != nil {
		e.listed()
	}
	return nil
}

func TestLimitReadsEachNodeOnceWhenTheListMoves(t *testing.T) {
	base, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { _ = base.Close() })
	named := storage.NewNamespacedEngine(base, "work")
	for _, id := range []string{"c", "e"} {
		_, err := named.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"M"}, Properties: map[string]any{"id": id}})
		require.NoError(t, err)
	}
	// "gone" has no node, so that a second list is asked for; in it c has another place.
	exec := NewStorageExecutor(&movedLabelIDs{Engine: named, lists: [][]storage.NodeID{{"gone", "c", "e"}, {"e", "gone", "c"}}}, QueryCachePolicy{MaxEntries: 0})
	result, err := exec.Execute(t.Context(), "MATCH (n:M) RETURN n.id LIMIT 2", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"c"}, {"e"}}, result.Rows)
}

// A node that loses the label between the list and the read is no match, so it takes no
// place of LIMIT. The write comes after the first list, or after the second.
func TestLimitCountsNodesThatHaveTheLabelWhenRead(t *testing.T) {
	for name, lists := range map[string][][]storage.NodeID{
		"first list":  {{"a", "b"}, {"b"}},
		"second list": {{"gone"}, {"gone", "a", "b"}, {"b"}},
	} {
		t.Run(name, func(t *testing.T) {
			base, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
			require.NoError(t, err)
			t.Cleanup(func() { _ = base.Close() })
			named := storage.NewNamespacedEngine(base, "work")
			node := func(id, label string) *storage.Node {
				return &storage.Node{ID: storage.NodeID(id), Labels: []string{label}, Properties: map[string]any{"id": id}}
			}
			for _, id := range []string{"a", "b"} {
				_, err := named.CreateNode(t.Context(), node(id, "M"))
				require.NoError(t, err)
			}
			store := &movedLabelIDs{Engine: named, lists: lists}
			store.listed = func() {
				if len(store.lists) == 1 { // what is left is the list after the write
					require.NoError(t, named.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node("a", "Other")}))
				}
			}
			result, err := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0}).Execute(t.Context(), "MATCH (n:M) RETURN n.id LIMIT 1", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{"b"}}, result.Rows)
		})
	}
}
