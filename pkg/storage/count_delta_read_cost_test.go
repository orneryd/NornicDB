package storage

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/dgraph-io/badger/v4"
	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// Compare repeated public reads before and after folding the same ledger.
// Folded keys remain in the LSM until compaction reclaims their tombstones.
func BenchmarkCountDeltaSnapshotRead(b *testing.B) {
	for _, mode := range []string{"fresh", "pending", "folded"} {
		b.Run(mode, func(b *testing.B) {
			engine, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngine(b.TempDir()))
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, engine.Close()) })
			ctx := b.Context()
			const changes = 3000
			require.NoError(b, engine.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
				if mode == "fresh" {
					return engine.adjustLabelCountInTxn(txn, "ns", "Item", changes)
				}
				for range changes {
					if err := engine.adjustLabelCountInTxn(txn, "ns", "Item", 1); err != nil {
						return err
					}
				}
				return nil
			}))
			if mode != "pending" {
				require.NoError(b, engine.foldLabelCountDeltas(ctx, "ns", "Item"))
			}
			req := CountStoreReadRequest{Kind: CountStoreNodesByLabel, Namespace: "ns", Name: "Item"}
			b.ReportAllocs()
			for b.Loop() {
				answer, err := engine.ReadCountStore(ctx, req)
				if err != nil || answer.Count != changes || !answer.DescribesRows {
					b.Fatalf("count %+v: %v", answer, err)
				}
			}
		})
	}
}

func TestCountDeltaSnapshotRead(t *testing.T) {
	ctx := t.Context()
	engine := newIsolatedBadgerEngine(t)
	request := CountStoreReadRequest{Kind: CountStoreNodesByLabel, Namespace: "test", Name: "Item"}
	check := func(r CountStoreReadRequest, expected int64) {
		t.Helper()
		answer, err := engine.ReadCountStore(ctx, r)
		require.NoError(t, err)
		require.True(t, answer.DescribesRows)
		require.Equal(t, expected, answer.Count)
	}
	insert := func(id NodeID) {
		t.Helper()
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Item"}})
		require.NoError(t, err)
	}
	insert("test:a")
	check(request, 1)
	other := request
	other.Namespace = "elsewhere"
	check(other, 0)
	check(request, 1)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := engine.ReadCountStore(cancelled, request)
	require.ErrorIs(t, err, context.Canceled)
	// A write at the same read timestamp sees its own pending changes.
	// Aborting the transaction must not publish its sum.
	abort := errors.New("abort")
	err = engine.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
		if err := engine.adjustLabelCountInTxn(txn, "test", "Item", 4); err != nil {
			return err
		}
		count, err := engine.readNamedCountInTxn(ctx, txn, countDeltaKindLabel, "test", "Item")
		if err != nil {
			return err
		}
		require.EqualValues(t, 5, count)
		return abort
	})
	require.ErrorIs(t, err, abort)
	check(request, 1)
	var backup bytes.Buffer
	require.NoError(t, engine.BackupTo(ctx, &backup))
	tx := beginPinnedTransaction(t, engine)
	t.Cleanup(func() { _ = tx.Rollback() })
	insert("test:b")
	check(request, 2)
	scoped, ok, err := tx.ScopeCountStoreRead(ctx, request)
	require.NoError(t, err)
	require.True(t, ok)
	check(scoped, 1)
	require.NoError(t, tx.Rollback())
	require.NoError(t, engine.foldLabelCountDeltas(ctx, "test", "Item"))
	check(request, 2)
	require.NoError(t, engine.RestoreFrom(ctx, &backup))
	check(request, 1)
	insert("test:c")
	check(request, 2)
}

func TestCountDeltaSnapshotFirstReadAfterOpen(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	engine, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	_, err = engine.CreateNode(ctx, &Node{ID: "test:a", Labels: []string{"Item"}})
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	reopened, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.True(t, reopened.countBaseFolded.Load())
	require.Zero(t, reopened.countDeltaSeq.Load())
	request := CountStoreReadRequest{Kind: CountStoreNodesByLabel, Namespace: "test", Name: "Item"}
	answer, err := reopened.ReadCountStore(ctx, request)
	require.NoError(t, err)
	require.EqualValues(t, 1, answer.Count)
	_, err = reopened.CreateNode(ctx, &Node{ID: "test:b", Labels: []string{"Item"}})
	require.NoError(t, err)
	answer, err = reopened.ReadCountStore(ctx, request)
	require.NoError(t, err)
	require.EqualValues(t, 2, answer.Count)
}
