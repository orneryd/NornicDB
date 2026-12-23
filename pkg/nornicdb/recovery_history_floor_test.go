package nornicdb

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestRecoverBadgerStoreRejectsEarlierTemporalAsOfTime reproduces N152-895 at
// the store rebuild the report names: a persistent store holds an account at
// balance 100 and a snapshot of it, only the journal holds the later balance
// change, and recoverBadgerStore rebuilds the store from that snapshot and
// journal. Before the rebuild db.temporal.asOf answered the earlier balance;
// afterwards that history is gone, so the call must fail explicitly instead of
// returning no row and no error, while current state still answers.
func TestRecoverBadgerStoreRejectsEarlierTemporalAsOfTime(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	ctx := t.Context()
	root := t.TempDir()

	// The damaged store's recovery inputs: a snapshot of the earlier state and
	// the journal entry of the later balance change.
	dataDir := filepath.Join(root, "data")
	require.NoError(t, os.MkdirAll(filepath.Join(dataDir, "snapshots"), 0755))
	walDir := filepath.Join(dataDir, "wal")

	source, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
		DataDir:       filepath.Join(root, "source"),
		EngineOptions: storage.EngineOptions{RetentionPolicy: storage.RetentionPolicy{MaxVersionsPerKey: 100}},
	}))
	require.NoError(t, err)
	sourceExec := cypher.NewStorageExecutor(storage.NewNamespacedEngine(source, "history"))
	_, err = sourceExec.Execute(ctx, "CREATE (a:Account {id: 'acct', balance: 100})", nil)
	require.NoError(t, err)
	noted := time.Now().UTC()

	wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, wal.Close()) })
	stored, err := source.AllNodes(ctx)
	require.NoError(t, err)
	require.Len(t, stored, 1)
	createdSeq, err := wal.AppendWithDatabaseReturningSeq(storage.OpCreateNode, storage.WALNodeData{Node: stored[0]}, "history")
	require.NoError(t, err)
	snapshotPath := filepath.Join(dataDir, "snapshots", "snapshot-20260101-000000.000000000.json")
	require.NoError(t, storage.SaveStreamingSnapshot(ctx, source, snapshotPath, storage.SnapshotOptions{Sequence: createdSeq}))

	_, err = sourceExec.Execute(ctx, "MATCH (a:Account {id: 'acct'}) SET a.balance = 200", nil)
	require.NoError(t, err)
	after, err := source.AllNodes(ctx)
	require.NoError(t, err)
	require.Len(t, after, 1)
	require.EqualValues(t, 200, after[0].Properties["balance"])
	updateSeq, err := wal.AppendWithDatabaseReturningSeq(storage.OpUpdateNode, storage.WALNodeData{Node: after[0]}, "history")
	require.NoError(t, err)
	require.Greater(t, updateSeq, createdSeq)
	require.NoError(t, wal.Close())

	const asOf = "CALL db.temporal.asOf($at, 'MATCH (a:Account) WHERE a.id = $id RETURN a.balance AS balance', {id: $id}) YIELD row RETURN row.balance"
	beforeRebuild, err := sourceExec.Execute(ctx, asOf, map[string]interface{}{"at": noted, "id": "acct"})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(100)}}, beforeRebuild.Rows)

	recovered, backupDir, err := fixtureowner.OwnResult3[*storage.BadgerEngine, string](t, storage.ErrStorageClosed)(recoverBadgerFromSnapshotAndWAL(ctx, dataDir, storage.BadgerOptions{DataDir: dataDir}))
	require.NoError(t, err)
	require.NotNil(t, recovered)
	require.DirExists(t, backupDir)

	rebuiltExec := cypher.NewStorageExecutor(storage.NewNamespacedEngine(recovered, "history"))
	current, err := rebuiltExec.Execute(ctx, "MATCH (a:Account) WHERE a.id = $id RETURN a.balance", map[string]interface{}{"id": "acct"})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(200)}}, current.Rows)

	_, err = rebuiltExec.Execute(ctx, asOf, map[string]interface{}{"at": noted, "id": "acct"})
	require.ErrorIs(t, err, storage.ErrHistoryNotRetained)

	covered, err := rebuiltExec.Execute(ctx, asOf, map[string]interface{}{"at": time.Now().UTC(), "id": "acct"})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(200)}}, covered.Rows)
}
