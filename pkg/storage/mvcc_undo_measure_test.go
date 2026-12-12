package storage

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMVCCUndoAdmissionExactTaggedSize(t *testing.T) {
	eng := createMVCCBadgerEngine(t)
	v := MVCCVersion{CommitSequence: 7}
	old := &Node{ID: "test:n", Properties: map[string]any{"body": strings.Repeat("abc", 26000)}}
	next := &Node{ID: old.ID, Properties: map[string]any{"body": "new"}}
	e := &Edge{ID: "test:e", StartNode: "test:n", EndNode: "test:b", Type: "T", Properties: map[string]any{"data": bytes.Repeat([]byte{0x94}, 40000)}}
	after := &Edge{ID: e.ID, StartNode: e.StartNode, EndNode: e.EndNode, Type: e.Type}
	for _, tc := range []struct {
		name    string
		undo    any
		measure func(*storeValueMeasure) error
	}{
		{"node", newMVCCNodeUndo(old, next, v), func(m *storeValueMeasure) error { return eng.archiveNodeUpdateBodyInTxn(m, old.ID, old, next, v, v) }},
		{"edge", newMVCCEdgeUndo(e, after, v), func(m *storeValueMeasure) error { return eng.archiveEdgeUpdateBodyInTxn(m, e.ID, e, after, v, v) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record, err := encodeMVCCUndo(tc.undo)
			require.NoError(t, err)
			require.Equal(t, mvccUndoRecordTag, record[0])
			m := &storeValueMeasure{limit: int64(len(record)), what: "undo record"}
			require.NoError(t, tc.measure(m))
			m.limit--
			require.ErrorIs(t, tc.measure(m), ErrStoreValueTooLarge)
		})
	}
}

func BenchmarkMeasureMVCCUndoArchive(b *testing.B) {
	eng := &BadgerEngine{retentionPolicy: RetentionPolicy{MaxVersionsPerKey: 10}}
	old := &Node{ID: "test:n", Properties: map[string]any{"body": strings.Repeat("abc", 128<<10)}}
	next := &Node{ID: old.ID, Properties: map[string]any{"body": "updated"}}
	m := &storeValueMeasure{limit: 2 << 20, what: "history"}
	b.ReportAllocs()
	for b.Loop() {
		if err := eng.archiveNodeUpdateBodyInTxn(m, old.ID, old, next, MVCCVersion{}, MVCCVersion{}); err != nil {
			b.Fatal(err)
		}
	}
}
