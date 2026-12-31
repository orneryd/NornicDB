package storage

import (
	"context"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestBadgerStartupRepairsLegacyEdgeAdjacency(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "badger")
	options := BadgerOptions{DataDir: dataDir, CatalogUpgradeV4: graphOnlyCatalogUpgradeV4()}
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
	if engine != nil {
		fixtureowner.Own(t, engine)
	}
	require.NoError(t, err)
	t.Cleanup(func() {
		if engine != nil {
			_ = engine.Close()
		}
	})

	startID := NodeID("repair:owner")
	endID := NodeID("repair:item")
	edgeID := EdgeID("repair:relationship")
	require.NoError(t, engine.BulkCreateNodes(t.Context(), []*Node{
		{ID: startID, Labels: []string{"Owner"}},
		{ID: endID, Labels: []string{"Item"}},
	}))
	require.NoError(t, engine.BulkCreateEdges(t.Context(), []*Edge{{
		ID: edgeID, StartNode: startID, EndNode: endID, Type: "HAS",
	}}))
	head, err := engine.loadEdgeMVCCHead(edgeID)
	require.NoError(t, err)

	// Older bulk writers persisted the edge body and head without these keys.
	require.NoError(t, engine.db.Update(func(txn *badger.Txn) error {
		outgoingKey, err := engine.mvccAdjacencyKeyString(mvccAdjacencyOutgoing, txn, startID, edgeID, head.Version)
		if err != nil {
			return err
		}
		incomingKey, err := engine.mvccAdjacencyKeyString(mvccAdjacencyIncoming, txn, endID, edgeID, head.Version)
		if err != nil {
			return err
		}
		for _, key := range [][]byte{outgoingKey, incomingKey} {
			if _, err := txn.Get(key); err != nil {
				return err
			}
			if err := txn.Delete(key); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, engine.writeSchemaVersion(storageVersionPropKeyDictV2))
	require.NoError(t, engine.Close())
	engine = nil

	unexpected, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
	if unexpected != nil {
		fixtureowner.Own(t, unexpected)
	}
	var upgradeErr *ErrStorageUpgradeRequired
	require.ErrorAs(t, err, &upgradeErr)
	require.Equal(t, storageVersionPropKeyDictV2, upgradeErr.OnDisk)
	require.Equal(t, storageVersionCurrent, upgradeErr.Current)

	options.AllowStorageUpgrade = true
	engine, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
	if engine != nil {
		fixtureowner.Own(t, engine)
	}
	require.NoError(t, err)
	version, err := engine.readSchemaVersion()
	require.NoError(t, err)
	require.Equal(t, storageVersionCurrent, version)
	reader, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, reader.SetNamespace("repair"))
	t.Cleanup(func() {
		if reader.Status == TxStatusActive {
			_ = reader.Rollback()
		}
	})

	outgoing, err := reader.ReadEdges(context.Background(), AdjacentEdgeRead{Node: startID})
	require.NoError(t, err)
	require.Len(t, outgoing, 1)
	require.Equal(t, edgeID, outgoing[0].ID)
	incoming, err := reader.ReadEdges(context.Background(), AdjacentEdgeRead{Direction: AdjacentIncoming, Node: endID})
	require.NoError(t, err)
	require.Len(t, incoming, 1)
	require.Equal(t, edgeID, incoming[0].ID)
}

func TestV3MigrationPreservesLegacyEdgeHistory(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		start, end           NodeID
		edge                 EdgeID
		initial, replacement map[string]any
		deleted              bool
	}{
		{name: "retained", start: "repair:a", end: "repair:b", edge: "repair:history", initial: map[string]any{"n": int64(1)}, replacement: map[string]any{"n": int64(2)}},
		{name: "deleted", start: "repair:from", end: "repair:to", edge: "repair:deleted", deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := BadgerOptions{
				DataDir:          filepath.Join(t.TempDir(), "badger"),
				CatalogUpgradeV4: graphOnlyCatalogUpgradeV4(),
				EngineOptions:    EngineOptions{RetentionPolicy: RetentionPolicy{MaxVersionsPerKey: 100}},
			}
			engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
			if engine != nil {
				fixtureowner.Own(t, engine)
			}
			require.NoError(t, err)
			t.Cleanup(func() {
				if engine != nil {
					_ = engine.Close()
				}
			})
			startID, endID := tc.start, tc.end
			edgeID := tc.edge
			require.NoError(t, engine.BulkCreateNodes(t.Context(), []*Node{{ID: startID}, {ID: endID}}))
			require.NoError(t, engine.BulkCreateEdges(t.Context(), []*Edge{{ID: edgeID, StartNode: startID, EndNode: endID, Type: "HAS", Properties: tc.initial}}))
			created, err := engine.loadEdgeMVCCHead(edgeID)
			require.NoError(t, err)
			require.NoError(t, engine.db.Update(func(txn *badger.Txn) error {
				out, err := engine.mvccAdjacencyKeyString(mvccAdjacencyOutgoing, txn, startID, edgeID, created.Version)
				if err != nil {
					return err
				}
				in, err := engine.mvccAdjacencyKeyString(mvccAdjacencyIncoming, txn, endID, edgeID, created.Version)
				if err != nil {
					return err
				}
				if err := txn.Delete(out); err != nil {
					return err
				}
				return txn.Delete(in)
			}))
			if tc.deleted {
				require.NoError(t, engine.DeleteEdge(t.Context(), edgeID))
			} else {
				require.NoError(t, engine.UpdateEdge(t.Context(), EdgeUpdateRequest{After: &Edge{ID: edgeID, StartNode: startID, EndNode: endID, Type: "HAS", Properties: tc.replacement}}))
			}
			require.NoError(t, engine.writeSchemaVersion(storageVersionPropKeyDictV2))
			require.NoError(t, engine.Close())
			engine = nil
			options.AllowStorageUpgrade = true
			engine, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
			if engine != nil {
				fixtureowner.Own(t, engine)
			}
			require.NoError(t, err)
			historical, err := engine.ReadAdjacentEdgesVisibleAt(context.Background(), AdjacentEdgeRead{Direction: AdjacentOutgoing, Node: startID}, created.Version)
			require.NoError(t, err)
			require.Len(t, historical, 1)
			if tc.deleted {
				require.Equal(t, edgeID, historical[0].ID)
				current, err := engine.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Node: startID})
				require.NoError(t, err)
				require.Empty(t, current)
			} else {
				require.Equal(t, int64(1), historical[0].Properties["n"])
			}
		})
	}
}

// TestRepairArchivedEdgeAdjacencyToleratesLegacyVersionKeys pins the
// V2→V3 migration's tolerance for the pre-fixed-width MVCC version key
// layout: [prefixMVCCEdge][string edgeID][0x00][version 16B]. Stores that
// predate the fixed-width rewrite keep such keys, and the archived-adjacency
// repair plus the runtime version scans must accept them (#752-style startup
// failure: "invalid mvcc edge version key: len=61").
func TestRepairArchivedEdgeAdjacencyToleratesLegacyVersionKeys(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = engine.Close()
	})

	startID := NodeID("legacy:owner")
	endID := NodeID("legacy:item")
	edgeID := EdgeID("legacy:relationship")
	require.NoError(t, engine.BulkCreateNodes(t.Context(), []*Node{
		{ID: startID, Labels: []string{"Owner"}},
		{ID: endID, Labels: []string{"Item"}},
	}))
	edge := &Edge{ID: edgeID, StartNode: startID, EndNode: endID, Type: "HAS"}
	require.NoError(t, engine.BulkCreateEdges(t.Context(), []*Edge{edge}))
	head, err := engine.loadEdgeMVCCHead(edgeID)
	require.NoError(t, err)

	// Drop the adjacency keys so the repair has something to restore.
	require.NoError(t, engine.db.Update(func(txn *badger.Txn) error {
		outgoingKey, err := engine.mvccAdjacencyKeyString(mvccAdjacencyOutgoing, txn, startID, edgeID, head.Version)
		if err != nil {
			return err
		}
		incomingKey, err := engine.mvccAdjacencyKeyString(mvccAdjacencyIncoming, txn, endID, edgeID, head.Version)
		if err != nil {
			return err
		}
		for _, key := range [][]byte{outgoingKey, incomingKey} {
			if err := txn.Delete(key); err != nil {
				return err
			}
		}
		return nil
	}))

	// Write a legacy variable-length version key exactly as the old writer
	// did: [prefix][string edgeID][0x00][version 16B].
	legacyKey := append([]byte{prefixMVCCEdge}, []byte(edgeID)...)
	legacyKey = append(legacyKey, 0x00)
	legacyKey = append(legacyKey, encodeMVCCSortVersion(head.Version)...)
	require.Equal(t, 1+len(edgeID)+1+16, len(legacyKey), "legacy layout length")
	payload, err := encodeMVCCEdgeRecord(edge, false)
	require.NoError(t, err)
	require.NoError(t, engine.db.Update(func(txn *badger.Txn) error {
		return txn.Set(legacyKey, payload)
	}))

	// The archived-adjacency repair must accept the legacy key.
	require.NoError(t, engine.repairArchivedEdgeAdjacency(context.Background()))

	// The check of the heads reads the record with the name in its key as well: a head
	// that is lost gets a version that is newer than it.
	require.NoError(t, engine.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(engine.mvccEdgeHeadKeyStringLookup(edgeID))
	}))
	require.NoError(t, engine.RebuildMVCCHeads(context.Background()))
	repaired, err := engine.GetEdgeCurrentHead(context.Background(), edgeID)
	require.NoError(t, err)
	require.False(t, repaired.Tombstoned)
	require.Positive(t, repaired.Version.Compare(head.Version))
	require.Equal(t, head.Version, repaired.FloorVersion)

	// Adjacency must be restored for the legacy-keyed edge.
	require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
		outgoingKey, err := engine.mvccAdjacencyKeyString(mvccAdjacencyOutgoing, txn, startID, edgeID, head.Version)
		if err != nil {
			return err
		}
		if _, err := txn.Get(outgoingKey); err != nil {
			return err
		}
		incomingKey, err := engine.mvccAdjacencyKeyString(mvccAdjacencyIncoming, txn, endID, edgeID, head.Version)
		if err != nil {
			return err
		}
		_, err = txn.Get(incomingKey)
		return err
	}))

	// Malformed keys still error rather than being silently skipped.
	_, err = extractEdgeVersionFromVersionKey([]byte{prefixMVCCEdge, 0, 0})
	require.Error(t, err)
	bad := append([]byte{prefixMVCCEdge}, []byte("legacy-shape-without-separator")...)
	_, err = extractEdgeVersionFromVersionKey(bad)
	require.Error(t, err)
}
