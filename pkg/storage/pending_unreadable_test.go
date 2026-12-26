package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// A node that can't be read now keeps its place in the pending index, is reported, and is
// found once it can be read. A node whose body does not decode is left out. Neither holds
// up the others. A damaged metadata record stands for the failed read.
func TestUnreadableNodeStaysPendingAndHoldsUpNoOther(t *testing.T) {
	engine := switchedOnEngine(t, 5)
	id := func(i int) NodeID { return NodeID(fmt.Sprintf("second:n%06d", i)) }
	write := func(change func(txn *badger.Txn) error) {
		require.NoError(t, engine.db.Update(change))
		engine.InvalidatePendingEmbeddingsIndex()
	}
	marked := func() (ids []NodeID) {
		require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
			for i := range 5 {
				if _, err := txn.Get(pendingEmbedKey(id(i))); err == nil {
					ids = append(ids, id(i))
				}
			}
			return nil
		}))
		return ids
	}
	unreadable, corrupt := id(0), id(1)
	write(func(txn *badger.Txn) error {
		if err := txn.Set(embeddingMetaKey(unreadable), []byte("damaged")); err != nil {
			return err
		}
		return txn.Set(nodeKey(corrupt), []byte("no node"))
	})
	added, err := engine.RefreshPendingEmbeddings(t.Context())
	require.ErrorIs(t, err, ErrPendingNodeUnreadable)
	require.ErrorContains(t, err, string(unreadable))
	require.Equal(t, 3, added)
	require.Equal(t, []NodeID{id(2), id(3), id(4)}, marked())

	write(func(txn *badger.Txn) error {
		if err := txn.Set(pendingEmbedKey(corrupt), nil); err != nil {
			return err
		}
		return txn.Set(pendingEmbedKey(unreadable), nil)
	})
	_, err = engine.RefreshPendingEmbeddings(t.Context())
	require.ErrorIs(t, err, ErrPendingNodeUnreadable)
	require.Equal(t, []NodeID{unreadable, id(2), id(3), id(4)}, marked())
	for i := 2; i < 5; i++ {
		node, err := FindEmbeddingCandidate(t.Context(), engine)
		require.NoError(t, err)
		require.Equal(t, id(i), node.ID)
		engine.MarkNodeEmbedded(node.ID)
	}
	node, err := FindEmbeddingCandidate(t.Context(), engine)
	require.ErrorIs(t, err, ErrPendingNodeUnreadable)
	require.Nil(t, node)
	require.Equal(t, []NodeID{unreadable}, marked())

	write(func(txn *badger.Txn) error { return txn.Delete(embeddingMetaKey(unreadable)) })
	_, err = engine.RefreshPendingEmbeddings(t.Context())
	require.NoError(t, err)
	node, err = FindEmbeddingCandidate(t.Context(), engine)
	require.NoError(t, err)
	require.Equal(t, unreadable, node.ID)
}

// The search passes over a database that has to wait. It keeps its markers, and asks again
// with each search, also when nothing was written meanwhile.
func TestSearchForPendingNodesPassesOverADatabase(t *testing.T) {
	engine := newTestBadgerEngineForPending(t)
	for _, id := range []NodeID{"a:1", "a:2", "b:1", "c:1", "c:2"} {
		_, err := engine.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}})
		require.NoError(t, err)
	}
	waits := map[string]bool{"a": true, "c": true}
	asked := 0
	find := func() NodeID {
		asked = 0
		node, err := FindAdmittedEmbeddingCandidate(t.Context(), engine, func(id NodeID) bool { asked++; return !waits[namespaceForNodeID(id)] })
		require.NoError(t, err)
		if node == nil {
			return ""
		}
		return node.ID
	}
	require.EqualValues(t, "b:1", find())
	engine.MarkNodeEmbedded("b:1")
	require.Empty(t, find())
	require.LessOrEqual(t, asked, 4, "once for each database, not for each node")
	require.Empty(t, find())
	require.Equal(t, 4, engine.PendingEmbeddingsCount())
	waits["c"] = false
	require.EqualValues(t, "c:1", find())
	waits["c"], waits["a"] = true, false
	require.EqualValues(t, "a:1", find())
	require.Equal(t, 4, engine.PendingEmbeddingsCount())
}

// An unknown view passes a refresh on to the store below, with its context and its error.
// What has no index is an error, and a view asks the rule of the store.
func TestRefreshOfPendingEmbeddingsThroughAView(t *testing.T) {
	engine := switchedOnEngine(t, 3)
	engine.SetEmbeddingLabelPolicy("second", nil, []string{"Secret"})
	view := NewNamespacedEngine(engine, "second")
	_, err := view.CreateNode(t.Context(), &Node{ID: "secret", Labels: []string{"Secret"}, Properties: map[string]any{"content": "text"}})
	require.NoError(t, err)
	unknown := struct {
		Engine
		EngineUnwrapper
	}{view, unwrapped{view}}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, layer := range []Engine{view, unknown} {
		_, err := RefreshPendingEmbeddings(canceled, layer)
		require.ErrorIs(t, err, context.Canceled)
	}
	added, err := RefreshPendingEmbeddings(t.Context(), unknown)
	require.NoError(t, err)
	require.Equal(t, 3, added)
	require.False(t, view.embedsNode(&Node{ID: "secret", Labels: []string{"Secret"}}))
	_, err = RefreshPendingEmbeddings(t.Context(), struct{ Engine }{view})
	require.ErrorContains(t, err, "no index")
}

type unwrapped struct{ inner Engine }

func (u unwrapped) GetInnerEngine() Engine { return u.inner }
