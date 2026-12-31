package storage

import (
	"context"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestBadgerMVCC_PruneMVCCKeyspaceInTxn_TombstoneReclaim_NodeAndEdge(t *testing.T) {
	engine := createMVCCBadgerEngine(t)
	v1 := MVCCVersion{CommitTimestamp: time.Now().UTC().Add(-2 * time.Minute), CommitSequence: 10}
	v2 := MVCCVersion{CommitTimestamp: time.Now().UTC().Add(-time.Minute), CommitSequence: 11}

	require.NoError(t, engine.withUpdate(context.Background(), updateRequest{}, func(txn *badger.Txn) error {
		if err := engine.writeNodeMVCCVersionInTxn(txn, &Node{ID: "test:n-reclaim", Labels: []string{"N"}}, v1); err != nil {
			return err
		}
		if err := engine.writeNodeMVCCTombstoneInTxn(txn, "test:n-reclaim", v2); err != nil {
			return err
		}
		if err := engine.writeNodeMVCCHeadWithFloorInTxn(txn, "test:n-reclaim", v2, true, v1); err != nil {
			return err
		}

		if err := engine.writeEdgeMVCCVersionInTxn(txn, &Edge{ID: "test:e-reclaim", StartNode: "test:n-reclaim", EndNode: "test:n-reclaim", Type: "R"}, v1); err != nil {
			return err
		}
		if err := engine.writeEdgeMVCCTombstoneInTxn(txn, "test:e-reclaim", v2); err != nil {
			return err
		}
		if err := engine.writeEdgeMVCCHeadWithFloorInTxn(txn, "test:e-reclaim", v2, true, v1); err != nil {
			return err
		}
		return nil
	}))

	deleted, err := engine.PruneMVCCVersions(t.Context(), MVCCPruneOptions{})
	require.NoError(t, err)
	require.EqualValues(t, 4, deleted)

	_, err = engine.GetNodeCurrentHead(context.Background(), "test:n-reclaim")
	require.ErrorIs(t, err, ErrNotFound)
	_, err = engine.GetEdgeCurrentHead(context.Background(), "test:e-reclaim")
	require.ErrorIs(t, err, ErrNotFound)
}
