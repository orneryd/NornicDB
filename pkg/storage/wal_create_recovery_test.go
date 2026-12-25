package storage

import (
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestOwnWALCreateWithLostReceipt(t *testing.T) {
	for _, scenario := range []string{"match", "upgrade", "different", "foreign", "partial"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			engine, wal := largeRecordEngine(t, dir, WALRecordsLarge)
			now := time.Unix(100, 0).UTC()
			makeNode := func(id string) *Node {
				return &Node{ID: NodeID("test:" + id), Labels: []string{"Doc"}, Properties: map[string]any{"value": id}, CreatedAt: now, UpdatedAt: now}
			}
			payload, err := EncodeEntityTransaction(EntityTransactionRequest{
				Namespace: "test", LogicalID: "lost", Mode: CommitModeDirect,
				Operations: []Operation{{Type: OpCreateNode, Node: makeNode("a")}, {Type: OpCreateNode, Node: makeNode("b")}},
			})
			require.NoError(t, err)
			largeRecordJournal(t, wal, payload)
			n, err := RecoverBufferedCommitsAtOpen(engine, wal)
			require.NoError(t, err)
			require.Equal(t, 1, n)
			key := bufferedCommitMarkerKey("test", "", "lost")
			require.NoError(t, engine.db.Update(func(txn *badger.Txn) error {
				if _, err := txn.Get(key); err != nil {
					return err
				}
				if scenario == "partial" {
					if err := txn.Delete(nodeKey("test:b")); err != nil {
						return err
					}
				}
				if scenario == "upgrade" {
					if err := txn.Delete(mvccSchemaVersionKey()); err != nil {
						return err
					}
				}
				return txn.Delete(key)
			}))
			if scenario == "different" {
				b := makeNode("b")
				b.Properties["value"] = "later"
				require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: b}))
			}
			replay := RecoverBufferedCommitsAtOpen
			if scenario == "foreign" {
				replay = RecoverBufferedCommits
			}
			if scenario == "upgrade" {
				crashClose(t, engine, wal)
				upgraded := reviewBindingEngine(t, dir, nil)
				version, err := upgraded.readSchemaVersion()
				require.NoError(t, err)
				require.Equal(t, storageVersionCurrent, version)
				require.NoError(t, upgraded.Close())
				engine, wal = largeRecordEngine(t, dir, WALRecordsLarge)
			}
			_, err = replay(engine, wal)
			if scenario != "match" && scenario != "upgrade" {
				require.Error(t, err)
				require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
					_, e := txn.Get(key)
					require.ErrorIs(t, e, badger.ErrKeyNotFound)
					return nil
				}))
				return
			}
			require.NoError(t, err)
			require.NoError(t, engine.db.View(func(txn *badger.Txn) error { _, e := txn.Get(key); return e }))
			for _, id := range []string{"a", "b"} {
				node, err := engine.GetNode(t.Context(), makeNode(id).ID)
				require.NoError(t, err)
				require.Equal(t, id, node.Properties["value"])
			}
			n, err = replay(engine, wal)
			require.NoError(t, err)
			require.Zero(t, n)
		})
	}
}
