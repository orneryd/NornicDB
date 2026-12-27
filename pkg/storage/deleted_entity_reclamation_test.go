package storage

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestDeletedEntityReclamation(t *testing.T) {
	for _, policy := range []struct {
		name      string
		retention RetentionPolicy
	}{
		{"head-only", RetentionPolicy{}},
		{"one-version", RetentionPolicy{MaxVersionsPerKey: 1}},
		{"many-versions", RetentionPolicy{MaxVersionsPerKey: 100}},
		{"expired-age", RetentionPolicy{MaxVersionsPerKey: 100, TTL: time.Nanosecond}},
	} {
		t.Run(policy.name, func(t *testing.T) {
			dir := t.TempDir()
			open := func() *BadgerEngine {
				b, err := NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, EngineOptions: EngineOptions{RetentionPolicy: policy.retention}})
				require.NoError(t, err)
				return b
			}
			b := open()
			defer func() { require.NoError(t, b.Close()) }()
			ctx := t.Context()
			const a, z, edge = NodeID("test:a"), NodeID("test:z"), EdgeID("test:e")
			require.NoError(t, b.BulkCreateNodes(ctx, []*Node{{ID: a}, {ID: z}}))
			require.NoError(t, b.CreateEdge(ctx, &Edge{ID: edge, StartNode: a, EndNode: z, Type: "NEXT"}))
			require.NoError(t, b.DeleteNode(ctx, a))
			_, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
			require.NoError(t, err)

			assertReclaimed := func() {
				_, ok := b.idDict.lookupNodeNumID(a)
				require.False(t, ok, "deleted node ID remains in memory")
				_, ok = b.idDict.lookupEdgeNumID(edge)
				require.False(t, ok, "deleted relationship ID remains in memory")
				require.NoError(t, b.db.View(func(txn *badger.Txn) error {
					for _, kind := range []byte{prefixMVCCNode, prefixMVCCEdge, prefixMVCCOutgoingAdj, prefixMVCCIncomingAdj, prefixMVCCPruneFloor, prefixMVCCEdgeHead, prefixIDDictEdgeForward, prefixIDDictEdgeReverse} {
						prefix := []byte{kind}
						it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
						it.Rewind()
						left := it.ValidForPrefix(prefix)
						it.Close()
						require.Falsef(t, left, "deleted entity residue in keyspace %02x", kind)
					}
					return nil
				}))
			}
			assertReclaimed()
			var stats MVCCPruneStats
			_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{Stats: &stats})
			require.NoError(t, err)
			require.Zero(t, stats.KeysProcessed)
			require.NoError(t, b.Close())
			b = open()
			assertReclaimed()
		})
	}
}

func TestDeletedEntityReclamationWaitsForAnOlderPhysicalView(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	ctx := t.Context()
	const a, z, oldEdge = NodeID("test:a"), NodeID("test:z"), EdgeID("test:old-edge")
	require.NoError(t, b.BulkCreateNodes(ctx, []*Node{{ID: a}, {ID: z}}))
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: oldEdge, StartNode: a, EndNode: z, Type: "NEXT"}))
	nodeNum, _ := b.idDict.lookupNodeNumID(a)
	edgeNum, _ := b.idDict.lookupEdgeNumID(oldEdge)

	// The transaction has a physical view before it first names a database.
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, b.DeleteNode(ctx, a))
	_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	nodeFree, edgeFree := b.IDDictFreelistPending()
	require.Zero(t, nodeFree)
	require.Zero(t, edgeFree)
	oldEdges, err := tx.IncidentEdges(ctx, a)
	require.NoError(t, err)
	require.Len(t, oldEdges, 1)
	require.Equal(t, oldEdge, oldEdges[0].ID)

	require.NoError(t, tx.Rollback())
	_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	b.idDict.setFreelistTTL(time.Nanosecond)
	const replacement, replacementEdge = NodeID("test:replacement"), EdgeID("test:replacement-edge")
	_, err = b.CreateNode(ctx, &Node{ID: replacement})
	require.NoError(t, err)
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: replacementEdge, StartNode: z, EndNode: replacement, Type: "BACK"}))
	gotNode, _ := b.idDict.lookupNodeNumID(replacement)
	gotEdge, _ := b.idDict.lookupEdgeNumID(replacementEdge)
	require.Equal(t, nodeNum, gotNode)
	require.Equal(t, edgeNum, gotEdge)
	got, err := b.ReadAdjacentEdgesVisibleAt(ctx, AdjacentEdgeRead{Direction: AdjacentOutgoing, Node: replacement}, maxMVCCVersion())
	require.NoError(t, err)
	require.Empty(t, got, "old outgoing adjacency must not follow the reused node or relationship number")
	got, err = b.ReadAdjacentEdgesVisibleAt(ctx, AdjacentEdgeRead{Direction: AdjacentIncoming, Node: replacement}, maxMVCCVersion())
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, replacementEdge, got[0].ID)
}

func TestRetirementInvalidatesAReusedNumericBinding(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	ctx := t.Context()
	const a, z, e = NodeID("test:a"), NodeID("test:z"), EdgeID("test:e")
	require.NoError(t, b.BulkCreateNodes(ctx, []*Node{{ID: a}, {ID: z}}))
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: e, StartNode: a, EndNode: z, Type: "NEXT"}))
	require.NoError(t, b.DeleteNode(ctx, a))

	// Exercise the publication guard without staging graph writes. The head
	// tombstones still own their numbers until retirement publishes.
	check := &BadgerTransaction{engine: b}
	check.recordReusedNumericID(bufferedNodeEntity, string(a))
	check.recordReusedNumericID(bufferedEdgeEntity, string(e))
	require.Len(t, check.reusedNumericIDs, 2)
	require.NoError(t, check.validateReusedNumericIDs(ctx))
	_, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	require.ErrorIs(t, check.validateReusedNumericIDs(ctx), ErrConflict)

	// Ordinary creates can use the same application IDs once retirement
	// finishes. New staged writes must resolve the new dictionary entries.
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.CreateNode(ctx, &Node{ID: a, Labels: []string{"Recreated"}})
	require.NoError(t, err)
	require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: e, StartNode: a, EndNode: z, Type: "NEXT", Properties: map[string]any{"recreated": true}}))
	require.NoError(t, tx.CommitContext(ctx))
	node, err := b.GetNode(ctx, a)
	require.NoError(t, err)
	require.Equal(t, []string{"Recreated"}, node.Labels)
	edge, err := b.GetEdge(ctx, e)
	require.NoError(t, err)
	require.Equal(t, true, edge.Properties["recreated"])
}

func TestDeletedEntityPhysicalReaderReportsMarkerDebt(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	ctx := t.Context()
	const id = NodeID("test:marker")
	_, err := b.CreateNode(ctx, &Node{ID: id})
	require.NoError(t, err)
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, b.DeleteNode(ctx, id))
	head, err := b.GetNodeCurrentHead(ctx, id)
	require.NoError(t, err)
	require.True(t, head.Tombstoned)
	var markerBytes int64
	require.NoError(t, b.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(b.mvccNodeVersionKeyStringLookup(id, head.Version))
		if err != nil {
			return err
		}
		markerBytes = item.ValueSize()
		return nil
	}))
	require.Positive(t, markerBytes)
	var stats MVCCPruneStats
	_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{Stats: &stats})
	require.NoError(t, err)
	require.Equal(t, markerBytes, stats.DebtBytes)
	require.Equal(t, int64(1), stats.DebtKeys)
	_, ok := b.idDict.lookupNodeNumID(id)
	require.True(t, ok)
	require.NoError(t, tx.Rollback())
	_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	_, ok = b.idDict.lookupNodeNumID(id)
	require.False(t, ok)
}

func TestDeletedEntityReclamationRespectsAgeAndHistoricalReader(t *testing.T) {
	b := createMVCCBadgerEngine(t)
	ctx := t.Context()
	const a, z, edge = NodeID("test:a"), NodeID("test:z"), EdgeID("test:edge")
	require.NoError(t, b.BulkCreateNodes(ctx, []*Node{{ID: a}, {ID: z}}))
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: edge, StartNode: a, EndNode: z, Type: "NEXT"}))
	before, err := b.GetEdgeCurrentHead(ctx, edge)
	require.NoError(t, err)
	historical, err := OpenHistoricalReadAtVersion(ctx, b, before.Version)
	require.NoError(t, err)
	defer historical.Close()
	require.NoError(t, b.DeleteNode(ctx, a))

	var stats MVCCPruneStats
	_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{MaxVersionsPerKey: 100, MinRetentionAge: time.Nanosecond, Stats: &stats})
	require.NoError(t, err)
	require.Positive(t, stats.DebtBytes)
	got, err := historical.GetEdge(ctx, edge)
	require.NoError(t, err)
	require.Equal(t, edge, got.ID)
	require.NoError(t, historical.Close())

	// The age floor retains this history even without an open reader.
	n, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{MaxVersionsPerKey: 100, MinRetentionAge: time.Hour})
	require.NoError(t, err)
	require.Zero(t, n)
	_, ok := b.idDict.lookupEdgeNumID(edge)
	require.True(t, ok)
	n, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{MaxVersionsPerKey: 100, MinRetentionAge: time.Nanosecond})
	require.NoError(t, err)
	require.Positive(t, n)
	_, ok = b.idDict.lookupEdgeNumID(edge)
	require.False(t, ok)
}

func TestDeletedEntityRetirementCanceledBeforeCommit(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	const id = NodeID("test:retire-abort")
	_, err := b.CreateNode(t.Context(), &Node{ID: id})
	require.NoError(t, err)
	require.NoError(t, b.DeleteNode(t.Context(), id))
	num, ok := b.idDict.lookupNodeNumID(id)
	require.True(t, ok)
	require.NoError(t, b.db.commitGate.LockContext(t.Context()))
	unlock := sync.OnceFunc(b.db.commitGate.Unlock)
	defer unlock()
	waiting := make(chan struct{}, 1)
	reset := setAdmissionWaitObserver(func(owner any, _ context.Context) {
		if owner == &b.db.commitGate {
			select {
			case waiting <- struct{}{}:
			default:
			}
		}
	})
	defer reset()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
		done <- err
	}()
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("prune never reached durability after staging retirement")
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	unlock()

	got, ok := b.idDict.lookupNodeNumID(id)
	require.True(t, ok)
	require.Equal(t, num, got)
	pending, _ := b.IDDictFreelistPending()
	require.Zero(t, pending)
	head, err := b.GetNodeCurrentHead(t.Context(), id)
	require.NoError(t, err)
	require.True(t, head.Tombstoned)
	require.Zero(t, countKeysWithPrefix(t, b, prefixIDFreelist))
	require.NoError(t, b.db.View(func(txn *badger.Txn) error {
		_, forwardErr := txn.Get(nodeIDForwardKey(id))
		_, reverseErr := txn.Get(append([]byte{prefixIDDictNodeReverse}, encodeNumID(num)...))
		return errors.Join(forwardErr, reverseErr)
	}))
	_, err = b.PruneMVCCVersions(t.Context(), MVCCPruneOptions{})
	require.NoError(t, err)
	_, ok = b.idDict.lookupNodeNumID(id)
	require.False(t, ok)
}

func TestDeletedEntityReclamationResumesAfterNewDeletion(t *testing.T) {
	b := newTestMemoryEngine(t).BadgerEngine
	ctx := t.Context()
	sweep := &mvccPrunePass{
		b:          b,
		ctx:        ctx,
		retirement: b.beginMVCCPruneRetirement(),
	}
	require.NoError(t, sweep.walk(prefixMVCCOutgoingAdj, nil))
	require.NoError(t, sweep.walk(prefixMVCCIncomingAdj, nil))
	b.mvccPruneResume = mvccPruneCursor{kind: slices.Index(mvccPruneKinds[:], prefixMVCCNode), retirement: sweep.retirement}
	const a, z, edge = NodeID("test:a"), NodeID("test:z"), EdgeID("test:edge")
	require.NoError(t, b.BulkCreateNodes(ctx, []*Node{{ID: a}, {ID: z}}))
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: edge, StartNode: a, EndNode: z, Type: "NEXT"}))
	require.NoError(t, b.DeleteNode(ctx, a))
	var stats MVCCPruneStats
	_, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{MaxRuntime: 3 * time.Second, Stats: &stats})
	require.NoError(t, err)
	require.False(t, stats.Partial)
	_, ok := b.idDict.lookupNodeNumID(a)
	require.True(t, ok, "a delete newer than the adjacency proof must wait for the next pass")
	_, ok = b.idDict.lookupEdgeNumID(edge)
	require.True(t, ok)
	_, err = b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	_, ok = b.idDict.lookupNodeNumID(a)
	require.False(t, ok)
	_, ok = b.idDict.lookupEdgeNumID(edge)
	require.False(t, ok)
}
