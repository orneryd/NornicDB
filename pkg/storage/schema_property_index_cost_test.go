package storage

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPropertyIndexPays(t *testing.T) {
	require.False(t, propertyIndexPays(0, 0, indexReadStart-1), "a small label is read at once")
	require.True(t, propertyIndexPays(0, 0, indexReadStart))
	require.False(t, propertyIndexPays(1, 0, indexReadStart+indexReadNodeKept-1))
	require.False(t, propertyIndexPays(1000, 0, 1000), "all nodes of a label")
	require.True(t, propertyIndexPays(1000, 0, 10000), "a tenth of a label that is not kept")
	require.False(t, propertyIndexPays(400, 0, 4000), "a tenth of a label that is kept")
	require.False(t, propertyIndexPays(1, 100000, 1000), "a long past")
	for _, nodes := range []int64{0, 63, 64, 1000, maxSnapshotNodeLabelCacheNodes, maxSnapshotNodeLabelCacheNodes + 1, 32000} {
		for _, past := range []int64{0, 7, 100000} {
			budget := propertyIndexBudget(past, nodes)
			require.Equal(t, budget >= 0, propertyIndexPays(0, past, nodes))
			if budget >= 0 {
				require.True(t, propertyIndexPays(budget, past, nodes))
			}
			require.False(t, propertyIndexPays(budget+1, past, nodes))
		}
	}
}

// A transaction goes through an index's past once, and again only after that
// past has changed.
func TestTransactionKeepsItsCopyOfAnIndexPast(t *testing.T) {
	f := newKeyedReadChurnFixture(t, 0, 0) // 300 nodes, key-000 to key-299
	move := func(i int) {
		before, err := f.engine.GetNode(f.ctx, NodeID(fmt.Sprintf("pd:person-%03d", i)))
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["id"] = fmt.Sprintf("moved-%03d", i)
		require.NoError(t, f.engine.UpdateNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	read := func() *transactionIndexPast {
		ids, answered, err := f.schema.PropertyIndexesIn(f.tx, true, true).Range(f.ctx, "Person", "id",
			PropertyIndexBounds{Lower: "key-010", HasLower: true, LowerInclusive: true, Upper: "key-020", HasUpper: true})
		require.NoError(t, err)
		require.True(t, answered)
		require.Len(t, ids, 10)
		require.Len(t, f.tx.indexPasts, 1)
		for _, copied := range f.tx.indexPasts {
			return copied
		}
		return nil
	}
	move(12)
	first := read()
	require.Same(t, first, read())
	move(200)
	second := read()
	require.NotSame(t, first, second)
	require.Equal(t, 2, second.listed)
}

// The copy never stands for a past that has changed: beside commits, commits that
// are stored and published later, transactions that end, an index made anew and a
// snapshot that moves, open transactions read by the index what they read of the
// nodes.
func TestTransactionIndexPastStaysCurrent(t *testing.T) {
	const people = 600
	f := newOwnKeyFixture(t, people, 0)
	ids := keyedNodeIDs("person", people)
	r := rand.New(rand.NewSource(3))
	key := func() string { return fmt.Sprintf("person-%05d", r.Intn(people)) }
	open := []*BadgerTransaction{f.begin(t), f.begin(t), f.begin(t)}
	answers, reused := 0, 0
	compare := func(step int, what string) {
		for _, tx := range open {
			low := r.Intn(people - 15)
			bounds := PropertyIndexBounds{Lower: fmt.Sprintf("person-%05d", low), HasLower: true, LowerInclusive: true, Upper: fmt.Sprintf("person-%05d", low+15), HasUpper: true}
			copies := make(map[*PropertyIndex]*transactionIndexPast, len(tx.indexPasts))
			for index, copied := range tx.indexPasts {
				copies[index] = copied
			}
			found, answered, err := f.schema.PropertyIndexesIn(tx, true, true).Range(f.ctx, "Person", "id", bounds)
			require.NoError(t, err)
			if !answered {
				continue
			}
			answers++
			for index, copied := range tx.indexPasts {
				if copies[index] == copied {
					reused++
				}
			}
			nodes, err := tx.GetNodesByLabel(f.ctx, "Person")
			require.NoError(t, err)
			var want []NodeID
			for _, node := range nodes {
				if bounds.contains(node.Properties["id"]) {
					want = append(want, node.ID)
				}
			}
			slices.Sort(want)
			slices.Sort(found)
			require.Equal(t, want, found, "step %d, after %s", step, what)
		}
	}
	for step := range 250 {
		what := "a commit"
		switch r.Intn(8) {
		case 0:
			what = "the end of a transaction" // the past is swept
			at := r.Intn(len(open))
			require.NoError(t, open[at].Rollback())
			open[at] = f.begin(t)
		case 1:
			what = "a BEGIN beside a stored commit"
			at := r.Intn(len(open))
			require.NoError(t, open[at].Rollback())
			publish := f.storeOnly(t, func() error { f.commit(t, setting("id", key()), ids[r.Intn(people)]); return nil })
			open[at] = f.begin(t)
			compare(step, what)
			publish()
			what = "its publication"
		case 2:
			what = "a snapshot that moved"
			tx := open[r.Intn(len(open))]
			tx.mu.Lock()
			err := tx.advanceSnapshotLocked(f.ctx, false)
			tx.mu.Unlock()
			require.NoError(t, err)
		case 3:
			if r.Intn(4) == 0 {
				what = "an index made anew"
				require.NoError(t, f.schema.DropIndex("person_id"))
				require.NoError(t, f.schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
				f.fillPropertyIndex(t)
			}
		default:
			f.commit(t, setting("id", key()), ids[r.Intn(people)], ids[r.Intn(people)])
		}
		compare(step, what)
		compare(step, what+", again")
	}
	require.Greater(t, answers, 500, "the index must have answered")
	require.Greater(t, reused, 100, "a copy must have been used again")
}
