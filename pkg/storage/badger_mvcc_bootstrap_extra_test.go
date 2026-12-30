package storage

import (
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestWriteMVCCHeadForFreshCreateInTxn_FloorEqualsVersion(t *testing.T) {
	cases := []struct {
		name         string
		writeAndRead func(*MemoryEngine, *badger.Txn, MVCCVersion) (MVCCHead, error)
	}{
		{"node", func(be *MemoryEngine, txn *badger.Txn, version MVCCVersion) (MVCCHead, error) {
			id := NodeID("test:fresh-node")
			if _, err := be.mvccNodeHeadKeyString(txn, id); err != nil {
				return MVCCHead{}, err
			}
			if err := be.writeNodeMVCCHeadForFreshCreateInTxn(txn, id, version); err != nil {
				return MVCCHead{}, err
			}
			return be.loadNodeMVCCHeadInTxn(txn, id)
		}},
		{"edge", func(be *MemoryEngine, txn *badger.Txn, version MVCCVersion) (MVCCHead, error) {
			id := EdgeID("test:fresh-edge")
			if _, err := be.mvccEdgeHeadKeyString(txn, id); err != nil {
				return MVCCHead{}, err
			}
			if err := be.writeEdgeMVCCHeadForFreshCreateInTxn(txn, id, version); err != nil {
				return MVCCHead{}, err
			}
			return be.loadEdgeMVCCHeadInTxn(txn, id)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			be := newTestMemoryEngine(t)
			require.NoError(t, be.db.Update(func(txn *badger.Txn) error {
				version, err := be.allocateMVCCVersion(t.Context(), txn, "test", time.Now().UTC())
				require.NoError(t, err)
				head, err := tc.writeAndRead(be, txn, version)
				require.NoError(t, err)
				require.Equal(t, 0, head.Version.Compare(version))
				require.Equal(t, 0, head.FloorVersion.Compare(version))
				require.False(t, head.Tombstoned)
				return nil
			}))
		})
	}
}

func TestAllocateMVCCVersion_FallsBackToTimestampOrderingWhenSequenceExhausted(t *testing.T) {
	be := newTestMemoryEngine(t)

	state, err := be.namespaceMVCC("test")
	require.NoError(t, err)
	state.seq.Store(maxMVCCCommitSequence)
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	state.highWaterNanos.Store(base.UnixNano())

	version := allocateMVCCVersionInTestUpdate(t, be, base.Add(-time.Hour))
	require.Equal(t, maxMVCCCommitSequence, version.CommitSequence)
	require.Equal(t, base.Add(time.Nanosecond), version.CommitTimestamp,
		"saturated allocator should fall back to a strictly increasing high-water timestamp")
	require.Equal(t, maxMVCCCommitSequence, state.seq.Load(), "allocator must not wrap back to zero on exhaustion")

	// Per-namespace fallback must reserve the maximum sequence before
	// using the timestamp-only fallback.
	persistedSeq, loadErr := be.loadPersistedNamespaceSequence("test")
	require.NoError(t, loadErr)
	require.Equal(t, maxMVCCCommitSequence, persistedSeq)
}
