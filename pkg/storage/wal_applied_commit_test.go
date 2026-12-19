package storage

import (
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestAppliedEntityRecoveryChecksNamespaceAndReplaysMissing(t *testing.T) {
	engine, wal := largeRecordEngine(t, t.TempDir(), WALRecordsLarge)
	for _, ns := range []string{"test", "other"} {
		id := NodeID(ns + ":a")
		payload, err := EncodeEntityTransaction(EntityTransactionRequest{
			Namespace: ns, LogicalID: "same-logical-id", Mode: CommitModeDirect,
			Operations: []Operation{{Type: OpCreateNode, Node: &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"ns": ns}}}},
		})
		require.NoError(t, err)
		require.NoError(t, wal.AppendWithDatabase(OpEntityCommit, walEntityCommitData{Payload: payload}, ns))
		n, err := RecoverBufferedCommitsAtOpen(engine, wal)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		stored, err := engine.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, ns, stored.Properties["ns"])
		n, err = RecoverBufferedCommitsAtOpen(engine, wal)
		require.NoError(t, err)
		require.Zero(t, n)
	}
}

func TestAppliedEntityRecoveryStillRejectsDamagedPayload(t *testing.T) {
	engine, wal := largeRecordEngine(t, t.TempDir(), WALRecordsLarge)
	payload, err := EncodeEntityTransaction(EntityTransactionRequest{
		Namespace: "test", LogicalID: "applied", Mode: CommitModeDirect,
		Operations: []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:a", Labels: []string{"Doc"}}}},
	})
	require.NoError(t, err)
	largeRecordJournal(t, wal, payload)
	n, err := RecoverBufferedCommitsAtOpen(engine, wal)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	largeRecordJournal(t, wal, payload[:len(payload)-1])
	n, err = RecoverBufferedCommitsAtOpen(engine, wal)
	require.Error(t, err)
	require.Zero(t, n)
}

func TestRecoveryReceiptKeyCurrentWriterOnly(t *testing.T) {
	payload, err := EncodeEntityTransaction(EntityTransactionRequest{
		Namespace: "test", LogicalID: "same-logical-id", Mode: CommitModeImplicit,
		Operations: []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:a", Labels: []string{"Doc"}}}},
	})
	require.NoError(t, err)
	for _, capture := range []uint8{0, 1, 2, 3} {
		body, err := marshalWALRecoveryPayload(nil, walEntityCommitData{Payload: payload, Capture: capture})
		require.NoError(t, err)
		key, ok := recoveryReceiptKey(body)
		require.True(t, ok)
		require.Equal(t, "test", key.namespace)
		require.Equal(t, "same-logical-id", key.logicalID)
		for end := 0; end < len(body); end++ {
			_, ok = recoveryReceiptKey(body[:end])
			require.False(t, ok)
		}
		_, ok = recoveryReceiptKey(append(body, 0))
		require.False(t, ok)
	}
	for _, record := range []walEntityCommitData{
		{Payload: payload, Capture: 255},
		{Payload: payload, Schema: &SnapshotSchema{Namespace: "test"}},
		{Payload: payload[:len(payload)-1]},
		{Payload: []byte{1, 2, 3}},
	} {
		body, err := marshalWALRecoveryPayload(nil, record)
		require.NoError(t, err)
		_, ok := recoveryReceiptKey(body)
		require.False(t, ok)
	}
}

func TestAppliedEntityRecoveryRejectsMissingLiveBody(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		engine, wal := largeRecordEngine(t, t.TempDir(), WALRecordsLarge)
		ctx := t.Context()
		const id NodeID = "test:accepted"
		payload, err := EncodeEntityTransaction(EntityTransactionRequest{
			Namespace: "test", LogicalID: "receipt", Mode: CommitModeDirect,
			Operations: []Operation{{Type: OpCreateNode, Node: &Node{ID: id, Labels: []string{"Doc"}}}},
		})
		require.NoError(t, err)
		require.NoError(t, wal.AppendWithDatabase(OpEntityCommit, walEntityCommitData{Payload: payload}, "test"))
		n, err := RecoverBufferedCommitsAtOpen(engine, wal)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		if deleted {
			require.NoError(t, engine.DeleteNode(ctx, id))
		} else {
			// Model the observed post-upgrade state without filling a volume.
			require.NoError(t, engine.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
				return txn.Delete(nodeKey(id))
			}))
		}
		seq := wal.Sequence()
		n, err = RecoverBufferedCommitsAtOpen(engine, wal)
		if deleted {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, ErrInvalidData)
		}
		require.Zero(t, n)
		require.Equal(t, seq, wal.Sequence())
	}
}
