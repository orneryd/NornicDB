package storage

import (
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// Older MERGE/delete/recreate sequences could leave a live relationship body
// with a tombstoned MVCC head. A clean-shutdown marker must not preserve that
// split view across upgrades: by-ID reads and transaction writes must agree.
func TestCleanLegacyRelationshipHeadsAreRepairedBeforeTransactions(t *testing.T) {
	engine, dir := createTestBadgerEngineOnDisk(t)
	ctx := t.Context()
	for i := 0; i < 20; i++ {
		start := NodeID(fmt.Sprintf("test:start-%d", i))
		end := NodeID(fmt.Sprintf("test:end-%d", i))
		edgeID := EdgeID(fmt.Sprintf("test:edge-%d", i))
		_, err := engine.CreateNode(ctx, &Node{ID: start, Labels: []string{"N"}})
		require.NoError(t, err)
		_, err = engine.CreateNode(ctx, &Node{ID: end, Labels: []string{"N"}})
		require.NoError(t, err)
		require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: edgeID, StartNode: start, EndNode: end, Type: "PD_COHELD"}))
		if i < 16 {
			head, err := engine.GetEdgeCurrentHead(ctx, edgeID)
			require.NoError(t, err)
			require.NoError(t, engine.AppendEdgeTombstone(edgeID, MVCCVersion{
				CommitTimestamp: head.Version.CommitTimestamp.Add(time.Nanosecond),
				CommitSequence:  head.Version.CommitSequence + 1,
			}))
		}
	}

	count, err := engine.EdgeCount(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 20, count)
	for i := 0; i < 16; i++ {
		edgeID := EdgeID(fmt.Sprintf("test:edge-%d", i))
		_, err := engine.GetEdge(ctx, edgeID)
		require.NoError(t, err, "the stored body remains live")
		head, err := engine.GetEdgeCurrentHead(ctx, edgeID)
		require.NoError(t, err)
		require.True(t, head.Tombstoned, "the fixture must carry the legacy head")
	}
	// v1.5.5's production marker certified node indexes but did not attest
	// live relationship heads. Exercise that exact old marker value.
	engine.startupNodeIndexesVerified = true
	require.NoError(t, engine.MarkCleanShutdown(ctx))
	requireCleanMarkerValue(t, engine, cleanWithNodeIndexes)
	require.NoError(t, engine.Close())

	var repairedHead MVCCHead
	for restart := 0; restart < 2; restart++ {
		func() {
			reopened, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			clean, err := reopened.ConsumeCleanShutdownMarker(ctx)
			require.NoError(t, err)
			require.True(t, clean)
			count, err = reopened.EdgeCount(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 20, count)
			for i := 0; i < 20; i++ {
				edgeID := EdgeID(fmt.Sprintf("test:edge-%d", i))
				head, err := reopened.GetEdgeCurrentHead(ctx, edgeID)
				require.NoError(t, err)
				require.False(t, head.Tombstoned, "restart %d edge %s", restart, edgeID)
				if i == 1 {
					if restart == 0 {
						repairedHead = head
					} else {
						require.Equal(t, repairedHead, head, "certified clean opens should skip another rebuild")
					}
				}
				tx, err := reopened.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				_, err = tx.GetEdge(ctx, edgeID)
				require.NoError(t, err, "transactions must see every counted relationship")
				require.NoError(t, tx.Rollback())
			}
			if restart == 0 {
				tx, err := reopened.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				edge, err := tx.GetEdge(ctx, "test:edge-0")
				require.NoError(t, err)
				edge.Properties = map[string]any{"probe": int64(1)}
				require.NoError(t, tx.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}))
				require.NoError(t, tx.Commit())
				require.NoError(t, reopened.MarkCleanShutdown(ctx))
				requireCleanMarkerValue(t, reopened, cleanWithNodeIndexesAndLiveEdgeHeads)
			} else {
				edge, err := reopened.GetEdge(ctx, "test:edge-0")
				require.NoError(t, err)
				require.EqualValues(t, 1, edge.Properties["probe"])
				tx, err := reopened.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				require.NoError(t, tx.DeleteEdge(ctx, "test:edge-0"))
				require.NoError(t, tx.Commit())
				require.NoError(t, reopened.DeleteNode(ctx, "test:start-0"))
			}
		}()
	}
}

func requireCleanMarkerValue(t *testing.T, engine *BadgerEngine, expected byte) {
	t.Helper()
	require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(cleanShutdownMarkerKey)
		if err != nil {
			return err
		}
		return item.Value(func(value []byte) error {
			require.Equal(t, []byte{expected}, value)
			return nil
		})
	}))
}

// A present but unknown marker does not certify clean derived state. Startup
// must take its existing unclean-rebuild route, which repairs old live edges.
func TestInvalidCleanMarkerRequiresMVCCRebuild(t *testing.T) {
	for _, value := range [][]byte{{9}, {cleanWithNodeIndexes, cleanWithLiveEdgeHeads}} {
		t.Run(fmt.Sprintf("marker-%x", value), func(t *testing.T) {
			engine, dir := createTestBadgerEngineOnDisk(t)
			ctx := t.Context()
			for _, id := range []NodeID{"test:a", "test:b"} {
				_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"N"}})
				require.NoError(t, err)
			}
			require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "REL"}))
			head, err := engine.GetEdgeCurrentHead(ctx, "test:e")
			require.NoError(t, err)
			require.NoError(t, engine.AppendEdgeTombstone("test:e", MVCCVersion{
				CommitTimestamp: head.Version.CommitTimestamp.Add(time.Nanosecond),
				CommitSequence:  head.Version.CommitSequence + 1,
			}))
			require.NoError(t, engine.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
				return txn.Set(cleanShutdownMarkerKey, value)
			}))
			require.NoError(t, engine.Close())

			reopened, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
			require.NoError(t, err)
			clean, err := reopened.ConsumeCleanShutdownMarker(ctx)
			require.NoError(t, err)
			require.False(t, clean, "an invalid marker must not skip startup recovery")
			require.NoError(t, reopened.RebuildMVCCHeads(ctx))
			head, err = reopened.GetEdgeCurrentHead(ctx, "test:e")
			require.NoError(t, err)
			require.False(t, head.Tombstoned)
		})
	}
}
