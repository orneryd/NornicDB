package storage

import (
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestHighPerformanceLabelChurnCompactsBeforeReopen(t *testing.T) {
	ctx := t.Context()
	options := BadgerOptions{DataDir: t.TempDir(), HighPerformance: true}
	engine, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
	require.NoError(t, err)

	_, err = engine.CreateNode(ctx, &Node{ID: "db:control", Labels: []string{"Control"}})
	require.NoError(t, err)
	for cycle := 0; cycle < 4; cycle++ {
		nodes := make([]*Node, 512)
		ids := make([]NodeID, len(nodes))
		for i := range nodes {
			ids[i] = NodeID(fmt.Sprintf("db:cycle-%d-%d", cycle, i))
			nodes[i] = &Node{ID: ids[i], Labels: []string{"Churn"}}
		}
		require.NoError(t, engine.BulkCreateNodes(ctx, nodes))
		matches, err := engine.GetNodesByLabel(ctx, "Churn")
		require.NoError(t, err)
		require.Len(t, matches, len(nodes))
		require.NoError(t, engine.BulkDeleteNodes(ctx, ids))
		matches, err = engine.GetNodesByLabel(ctx, "Churn")
		require.NoError(t, err)
		require.Empty(t, matches)
	}
	_, err = engine.CreateNode(ctx, &Node{ID: "db:after-churn"})
	require.NoError(t, err)
	require.NoError(t, engine.Close())

	reopened, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
	require.NoError(t, err)
	matches, err := reopened.GetNodesByLabel(ctx, "Churn")
	require.NoError(t, err)
	require.Empty(t, matches)
	matches, err = reopened.GetNodesByLabel(ctx, "Control")
	require.NoError(t, err)
	require.Len(t, matches, 1)
	require.Equal(t, NodeID("db:control"), matches[0].ID)

	require.NoError(t, reopened.db.View(func(txn *badger.Txn) error {
		opts := badgerPrefixIteratorOptions(labelIndexPrefix("Churn"))
		opts.AllVersions = true
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Rewind()
		require.False(t, it.Valid(), "the retired label range should have no deletion markers to walk")
		return nil
	}))
}
