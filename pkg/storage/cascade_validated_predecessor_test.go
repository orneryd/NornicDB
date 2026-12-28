package storage

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// These controls assert rejection and atomicity, not the phase or wrapper of
// corruption errors. Early full validation may reject an unselected value sooner.
func TestCascadeDeleteRejectsMalformedPredecessor(t *testing.T) {
	for _, property := range []string{"k", "payload"} {
		t.Run(property, func(t *testing.T) {
			b := relationshipUniqueRetentionEngine(t)
			ctx := t.Context()
			const marker = "cascade-invalid-extension-sentinel"
			edge := &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "payload": "ordinary"}}
			edge.Properties[property] = marker
			require.NoError(t, b.CreateEdge(ctx, edge))
			require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
			encoded, err := msgpack.Marshal(marker)
			require.NoError(t, err)
			var damaged []byte
			require.NoError(t, b.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
				item, err := txn.Get(edgeKey(edge.ID))
				if err != nil {
					return err
				}
				body, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				require.Equal(t, 1, bytes.Count(body, encoded))
				// Registered extension60 with unsupported experimental codec0. Projected
				// skip can accept its framing; the canonical full decoder must reject it.
				damaged = bytes.Replace(body, encoded, []byte{0xc7, 0x01, 0x3c, 0x00}, 1)
				return txn.Set(edgeKey(edge.ID), damaged)
			}))
			tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			require.NoError(t, tx.SetNamespace("test"))
			require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
			require.ErrorContains(t, tx.Commit(), "unsupported codec 0")
			_, err = b.GetNode(ctx, "test:a")
			require.NoError(t, err, "failed cascade must not delete its node")
			require.NoError(t, b.withView(func(txn *badger.Txn) error {
				item, err := txn.Get(edgeKey(edge.ID))
				if err != nil {
					return err
				}
				body, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				require.Equal(t, damaged, body, "failed cascade must preserve the physical predecessor")
				return nil
			}))
			index := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}]
			ids, err := index.index.LookupFull(ctx, edge.Properties["k"])
			require.NoError(t, err)
			require.Equal(t, []NodeID{"test:e"}, ids, "failed cascade must preserve raw postings")
		})
	}
}

func TestCascadeDeletePhysicalIndexedAndUnindexedPredecessors(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	for _, edge := range []*Edge{
		{ID: "test:indexed", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "payload": "discard"}},
		{ID: "test:unindexed", StartNode: "test:a", EndNode: "test:b", Type: "U", Properties: map[string]any{"payload": "discard"}},
	} {
		require.NoError(t, b.CreateEdge(ctx, edge))
	}
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
	require.NoError(t, tx.Commit())
	for _, id := range []EdgeID{"test:indexed", "test:unindexed"} {
		_, err := b.GetEdge(ctx, id)
		require.ErrorIs(t, err, ErrNotFound)
	}
	reader, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	incident, err := reader.IncidentEdges(ctx, "test:b")
	require.NoError(t, err)
	require.Empty(t, incident, "surviving endpoint must have no MVCC adjacency")
	index := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}]
	ids, err := index.index.LookupFull(ctx, int64(7))
	require.NoError(t, err)
	require.Empty(t, ids)
}

func TestCascadeDeleteOwnPredecessorOperations(t *testing.T) {
	for _, mode := range []string{"update", "endpoint", "type", "recreate", "fresh"} {
		t.Run(mode, func(t *testing.T) {
			b := relationshipUniqueRetentionEngine(t)
			ctx := t.Context()
			edge := func(value int64, start, end NodeID) *Edge {
				return &Edge{ID: "test:e", StartNode: start, EndNode: end, Type: "T", Properties: map[string]any{"k": value}}
			}
			if mode != "fresh" {
				require.NoError(t, b.CreateEdge(ctx, edge(7, "test:a", "test:b")))
			}
			for _, typ := range []string{"T", "U"} {
				require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", typ, []string{"k"}))
			}
			tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			require.NoError(t, tx.SetNamespace("test"))
			if mode == "update" {
				require.NoError(t, tx.UpdateEdge(ctx, EdgeUpdateRequest{After: edge(9, "test:a", "test:b")}))
			}
			if mode == "fresh" {
				require.NoError(t, tx.CreateEdge(ctx, edge(9, "test:a", "test:b")))
			}
			if mode == "endpoint" {
				require.NoError(t, tx.UpdateEdge(ctx, EdgeUpdateRequest{After: edge(9, "test:a", "test:c")}))
			}
			if mode == "type" {
				changed := edge(9, "test:a", "test:b")
				changed.Type = "U"
				require.NoError(t, tx.UpdateEdge(ctx, EdgeUpdateRequest{After: changed}))
			}
			require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
			if mode == "recreate" {
				require.NoError(t, tx.CreateEdge(ctx, edge(11, "test:c", "test:d")))
			}
			require.NoError(t, tx.Commit())
			index := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}]
			for _, value := range []int64{7, 9, 11} {
				ids, err := index.index.LookupFull(ctx, value)
				require.NoError(t, err)
				if mode == "recreate" && value == 11 {
					require.Equal(t, []NodeID{"test:e"}, ids)
				} else {
					require.Empty(t, ids)
				}
			}
			other := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "U", relationshipPropertyKey([]string{"k"})}]
			for _, value := range []int64{7, 9, 11} {
				ids, err := other.index.LookupFull(ctx, value)
				require.NoError(t, err)
				require.Empty(t, ids, "own type change must not leave a posting on either type")
			}
			reader, err := b.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = reader.Rollback() })
			old, err := reader.IncidentEdges(ctx, "test:b")
			require.NoError(t, err)
			require.Empty(t, old)
			if mode == "recreate" {
				got, err := reader.IncidentEdges(ctx, "test:c")
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.Equal(t, EdgeID("test:e"), got[0].ID)
				require.EqualValues(t, 11, got[0].Properties["k"])
			} else {
				current, err := reader.IncidentEdges(ctx, "test:c")
				require.NoError(t, err)
				require.Empty(t, current, "own endpoint update must not leave its new adjacency")
				_, err = reader.GetEdge(ctx, "test:e")
				require.ErrorIs(t, err, ErrNotFound)
			}
		})
	}
}

// The registration wait follows the preparation mode decision. A snapshot
// admitted there must still get full history when materialization starts.
func TestCascadeDeleteHistoryReaderArrivesDuringProjectionWait(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	const payload = "historical-unselected-payload"
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "payload": payload}}))
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
	writer, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Rollback() })
	require.NoError(t, writer.SetNamespace("test"))
	require.NoError(t, writer.DeleteGraphNode(ctx, "test:a", CascadeEdges))
	waiting := make(chan struct{}, 1)
	t.Cleanup(setAdmissionWaitObserver(func(owner any, _ context.Context) {
		if owner == &b.relationshipUniqueIndexes.registration {
			select {
			case waiting <- struct{}{}:
			default:
			}
		}
	}))
	b.relationshipUniqueIndexes.registration.Lock()
	var once sync.Once
	release := func() { once.Do(b.relationshipUniqueIndexes.registration.Unlock) }
	done := make(chan error, 1)
	var tasks sync.WaitGroup
	t.Cleanup(func() { cancel(); release(); tasks.Wait() })
	tasks.Add(1)
	go func() { defer tasks.Done(); done <- writer.CommitContext(ctx) }()
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not wait for index registration")
	}
	reader, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.GetNode(ctx, "test:a")
	require.NoError(t, err)
	require.True(t, b.mustArchiveForHistory())
	release()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("commit did not finish after index registration release: ", ctx.Err())
	}
	old, err := reader.GetEdge(ctx, "test:e")
	require.NoError(t, err)
	require.Equal(t, payload, old.Properties["payload"])
	require.EqualValues(t, 7, old.Properties["k"])
	index := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}]
	ids, err := index.index.LookupFull(ctx, int64(7))
	require.NoError(t, err)
	require.Empty(t, ids)
}
