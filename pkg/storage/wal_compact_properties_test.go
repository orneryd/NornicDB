package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestWALCompactPropertyWire(t *testing.T) {
	payload := bytes.Repeat([]byte{17}, 72<<10)
	node := func(id NodeID, rev int64) *Node {
		return &Node{ID: id, Properties: map[string]any{"blob": bytes.Clone(payload), "rev": rev, "nested": map[string]any{"part": bytes.Clone(payload)}, "custom": semanticResettingProperty(rev)}}
	}
	edge := func(rev int64) *Edge {
		return &Edge{ID: "test:n", StartNode: "test:n", EndNode: "test:m", Type: "test", Properties: map[string]any{"blob": bytes.Clone(payload), "rev": rev}}
	}
	a, b, c := node("test:n", 1), node("test:n", 2), node("test:n", 3)
	delete(b.Properties, "nested")
	ops := []Operation{{Type: OpCreateNode, Node: a}, {Type: OpCreateEdge, Edge: edge(1)}, {Type: OpUpdateNode, Node: b}, {Type: OpUpdateEdge, Edge: edge(2)}, {Type: OpDeleteNode, NodeID: a.ID}, {Type: OpCreateNode, Node: c}, {Type: OpUpdateNode, Node: node(a.ID, 4)}}
	data, err := EncodeEntityTransaction(EntityTransactionRequest{Namespace: "test", LogicalID: "same", Mode: CommitModeExplicit, Operations: ops})
	require.NoError(t, err)
	compressed := compactWALPropertyPayload(data, ops)
	require.True(t, bytes.HasPrefix(compressed, walPropertyMagic[:]))
	require.Less(t, len(compressed), len(data)-3*len(payload))
	expanded, err := expandWALPropertyPayload(compressed)
	require.NoError(t, err)
	require.Equal(t, data, expanded)
	_, _, err = DecodeEntityTransaction(compressed)
	require.Error(t, err)
	want, expected, err := DecodeEntityTransaction(data)
	require.NoError(t, err)
	got, actual, err := decodeWALEntityPayload(compressed)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, expected, actual)
	actual[2].Node.Properties["blob"].([]byte)[0] = 99
	require.Equal(t, byte(17), actual[0].Node.Properties["blob"].([]byte)[0])
	actual[6].Node.Properties["nested"].(map[string]any)["part"].([]byte)[0] = 88
	require.Equal(t, byte(17), actual[5].Node.Properties["nested"].(map[string]any)["part"].([]byte)[0])
	only := []Operation{{Type: OpCreateNode, Node: a}, {Type: OpDeleteNode, NodeID: a.ID}, {Type: OpCreateNode, Node: c}}
	data, err = EncodeEntityTransaction(EntityTransactionRequest{Namespace: "test", LogicalID: "reset", Operations: only})
	require.NoError(t, err)
	require.Equal(t, data, compactWALPropertyPayload(data, only))
}

func TestWALCompactPropertyExpansionAdmission(t *testing.T) {
	for _, bad := range []struct {
		name                       string
		size, count, at, source, n uint32
		literal                    int
	}{
		{"size", walPropertyMaxTransaction + 1, 1, 1024, 0, 1024, 1024},
		{"missing table", 4096, 32, 1024, 0, 1024, 0},
		{"future", 2048, 1, 1024, 1024, 1024, 1024},
		{"overlap", 2048, 1, 512, 0, 1024, 1024},
		{"end", 2048, 1, 1025, 0, 1024, 1024},
		{"short literals", 2048, 1, 1024, 0, 1024, 1000},
		{"tiny refs", 2048, 1, 1024, 0, 4, 1000},
	} {
		t.Run(bad.name, func(t *testing.T) {
			data := make([]byte, 24+bad.literal)
			copy(data, walPropertyMagic[:])
			for i, n := range []uint32{bad.size, bad.count, bad.at, bad.source, bad.n} {
				binary.LittleEndian.PutUint32(data[4+i*4:], n)
			}
			output, err := expandWALPropertyPayload(data)
			require.ErrorIs(t, err, ErrInvalidData)
			require.Nil(t, output)
		})
	}
}

func TestWALCompactPropertyMixedEncryptedReopen(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	key := bytes.Repeat([]byte{8}, 32)
	dir := t.TempDir()
	open := func(compact bool) *WAL {
		cfg := DefaultWALConfig()
		cfg.EncryptionKey = key
		cfg.CompactEntityProperties = compact
		wal, err := NewWAL(dir, cfg)
		require.NoError(t, err)
		return testfixture.OwnChecked(t, wal)
	}
	legacy := open(false)
	native := newTestMemoryEngine(t)
	old := testfixture.OwnChecked(t, NewWALEngine(native, legacy))
	node := &Node{ID: "test:entity", Properties: map[string]any{"blob": strings.Repeat("aa", 24<<10), "rev": int64(0)}}
	_, err := old.CreateNode(t.Context(), node)
	require.NoError(t, err)
	require.NoError(t, legacy.Close())
	wal := open(true)
	service := testfixture.OwnChecked(t, NewWALEngine(native, wal))
	tx, err := service.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	const updates = 7
	for i := range updates {
		updated := copyNode(node)
		updated.Properties["rev"] = int64(i + 1)
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: updated, Policy: ClientNodeEdits}))
	}
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "compact-test"})
	require.NoError(t, err)
	defer prepared.Abort()
	receipt, err := service.SubmitEntityCommit(t.Context(), prepared, nil)
	require.NoError(t, err)
	require.NoError(t, receipt.WaitOutcome(t.Context()).Err)
	require.NoError(t, wal.Close())
	down := open(false)
	require.NoError(t, down.Close())
	entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, key)
	require.NoError(t, err)
	var formats []bool
	for _, entry := range entries {
		if entry.Operation == OpEntityCommit {
			var r walEntityCommitData
			require.NoError(t, decodeRecoveryPayload(entry.Data, &r))
			formats = append(formats, bytes.HasPrefix(r.Payload, walPropertyMagic[:]))
			if bytes.HasPrefix(r.Payload, walPropertyMagic[:]) {
				full, expandErr := expandWALPropertyPayload(r.Payload)
				require.NoError(t, expandErr)
				require.LessOrEqual(t, len(r.Payload), len(full)/3, "this native record must exercise in-place compaction")
			}
			_, _, err = r.decode()
			require.NoError(t, err)
		}
	}
	require.Equal(t, []bool{false, true}, formats)
	recovered := newTestMemoryEngine(t)
	_, _, err = RecoverIntoEngineWithKey(t.Context(), recovered, dir, "", key)
	require.NoError(t, err)
	image, err := recovered.GetNode(t.Context(), node.ID)
	require.NoError(t, err)
	require.EqualValues(t, updates, image.Properties["rev"])
	require.Equal(t, node.Properties["blob"], image.Properties["blob"])
}

func TestWALCompactPropertiesPreservesLogicalAdmission(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	cfg := DefaultWALConfig()
	cfg.RecordPolicy = WALRecordsLarge
	cfg.CompactEntityProperties = true
	wal, err := NewWAL(t.TempDir(), cfg)
	require.NoError(t, err)
	testfixture.OwnChecked(t, wal)
	value := strings.Repeat("q", 3<<20)
	var ops []Operation
	for i := range 6 {
		ops = append(ops, Operation{Type: OpUpdateNode, Node: &Node{ID: "test:n", Properties: map[string]any{"big": value, "rev": i}}})
	}
	data, err := EncodeEntityTransaction(EntityTransactionRequest{Namespace: "test", LogicalID: "large", Operations: ops})
	require.NoError(t, err)
	require.Greater(t, len(data), int(walMaxEntrySize))
	record := walEntityCommitData{Payload: data}
	wal.compactProperties(&record, ops, "test")
	require.True(t, record.expandedLarge)
	require.Less(t, len(record.Payload), int(walMaxEntrySize))
	var attempts int
	_, err = wal.appendDecidingLargeRecord(OpEntityCommit, &record, "test", func() error { attempts++; return ErrInvalidData })
	require.ErrorIs(t, err, ErrInvalidData)
	require.Equal(t, 1, attempts)
	require.Empty(t, walClientEntries(t, wal))
	c := DefaultWALConfig()
	c.CompactEntityProperties = true
	c.RecordPolicy = WALRecordsStandard
	standard, err := NewWAL(t.TempDir(), c)
	require.NoError(t, err)
	testfixture.OwnChecked(t, standard)
	record = walEntityCommitData{Payload: data}
	standard.compactProperties(&record, ops, "test")
	require.False(t, record.expandedLarge)
	require.False(t, bytes.HasPrefix(record.Payload, walPropertyMagic[:]))
}

func TestWALCompactPropertyPublicDisplayWithManagedReferences(t *testing.T) {
	blob := bytes.Repeat([]byte{9}, 48<<10)
	vector := [][]float32{{1, 2}}
	digest, err := managedVectorFingerprint(t.Context(), vector)
	require.NoError(t, err)
	req := EntityTransactionRequest{Namespace: "test", LogicalID: "public", Mode: CommitModeExplicit}
	for i := range 2 {
		req.Operations = append(req.Operations, Operation{Type: OpUpdateNode, Node: &Node{ID: "test:n", ChunkEmbeddings: vector, Properties: map[string]any{"blob": blob, "revision": i}}})
		req.VectorReferences.entries = append(req.VectorReferences.entries, managedVectorReference{Change: uint32(i), Digest: digest})
	}
	portable, err := EncodeEntityTransaction(req)
	require.NoError(t, err)
	compact := compactWALPropertyPayload(portable, req.Operations)
	require.True(t, bytes.HasPrefix(compact, walPropertyMagic[:]))
	record := walEntityCommitData{Payload: compact}
	raw, err := marshalWALRecoveryPayload(nil, record)
	require.NoError(t, err)
	display, err := EntryPayloadJSON(WALEntry{Operation: OpEntityCommit, Data: raw})
	require.NoError(t, err)
	var result walEntityCommitData
	require.NoError(t, json.Unmarshal([]byte(display), &result))
	require.Equal(t, portable, result.Payload)
	envelope, ops, err := DecodeEntityTransaction(result.Payload)
	require.NoError(t, err)
	got, changes, err := record.decode()
	require.NoError(t, err)
	require.Equal(t, envelope, got)
	require.Equal(t, ops, changes)
	bad, err := marshalWALRecoveryPayload(nil, walEntityCommitData{Payload: compact[:8]})
	require.NoError(t, err)
	_, err = EntryPayloadJSON(WALEntry{Operation: OpEntityCommit, Data: bad})
	require.ErrorIs(t, err, ErrInvalidData)
}

func TestWALCompactPropertiesNativeCommit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		compact bool
		policy  WALRecordPolicy
	}{
		{"standard/default", false, WALRecordsStandard}, {"standard/compact", true, WALRecordsStandard},
		{"large/default", false, WALRecordsLarge}, {"large/compact", true, WALRecordsLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			b := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: dir, wal: true, synchronous: true, manualDrain: true, records: tc.policy, compactProperties: tc.compact})
			w := b.bufferedCommitWAL
			wrapper := testfixture.OwnChecked(t, NewWALEngine(b, w))
			tx, err := wrapper.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, tx.SetNamespace("test"))
			body := strings.Repeat("native", 8<<10)
			id := NodeID("test:n")
			_, err = tx.CreateNode(t.Context(), &Node{ID: id, Properties: map[string]any{"blob": body}})
			require.NoError(t, err)
			for i := range 3 {
				journalReplayUpdate(t, t.Context(), tx, id, func(n *Node) { n.Properties["rev"] = int64(i + 1) })
			}
			require.NoError(t, wrapper.CommitTransaction(t.Context(), tx))
			entries := walClientEntries(t, w)
			require.Len(t, entries, 1)
			entry := entries[0]
			require.Equal(t, OpEntityCommit, entry.Operation)
			var record walEntityCommitData
			require.NoError(t, decodeRecoveryPayload(entry.Data, &record))
			// This route collapses the create and subsequent edits to one final
			// image. Opting in must leave its standalone payload canonical.
			require.False(t, bytes.HasPrefix(record.Payload, walPropertyMagic[:]))
			envelope, ops, err := record.decode()
			require.NoError(t, err)
			require.Equal(t, envelope.LogicalTxID, GetEntryTxID(entry))
			require.Len(t, ops, 1)
			require.Equal(t, OpCreateNode, ops[0].Type)
			standby := newTestMemoryEngine(t)
			_, _, err = RecoverIntoEngine(t.Context(), standby, w.Config().Dir, "")
			require.NoError(t, err)
			node, err := standby.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, body, node.Properties["blob"])
			require.EqualValues(t, 3, node.Properties["rev"])
		})
	}
}
