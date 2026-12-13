package storage

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"unsafe"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestCaptureReusesOnlyMatchingEncodedStrings(t *testing.T) {
	e := newTestEngine(t)
	require.NoError(t, e.withUpdate(t.Context(), updateRequest{}, func(txn *badger.Txn) error {
		original := strings.Repeat("文", 1024)
		body, err := e.encodeTokenizedProperties(txn, "ns", map[string]any{"s": original, "bin": []byte(original), "nums": []int64{4, 5}})
		require.NoError(t, err)
		base, err := e.decodeSelectedProperties(nil, "ns", body, nil, nil, nil)
		require.NoError(t, err)
		known := strings.Clone(original)
		reused, err := e.decodeWithKnownStrings(nil, "ns", body, nil, nil, nil, map[string]any{"s": known, "bin": known, "nums": known})
		require.NoError(t, err)
		require.Equal(t, base, reused)
		require.True(t, unsafe.StringData(reused["s"].(string)) == unsafe.StringData(known))
		changed, err := e.decodeWithKnownStrings(nil, "ns", body, nil, nil, nil, map[string]any{"s": strings.Repeat("a", len(known))})
		require.NoError(t, err)
		require.Equal(t, base, changed)
		raw := append([]byte(nil), body...)
		pos := bytes.Index(raw, []byte(original))
		require.NotEqual(t, -1, pos)
		_, err = e.decodeWithKnownStrings(nil, "ns", raw[:pos+1], nil, nil, nil, map[string]any{"s": known})
		require.Error(t, err)
		return nil
	}))
}

func TestPreparedCaptureSharesDecodedStringAndDetachesMutableProperties(t *testing.T) {
	e := newTestEngine(t)
	tx, err := e.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	text := strings.Repeat("stored text ", 256)
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:document", ChunkEmbeddings: [][]float32{{1, 2}}, Properties: map[string]any{"text": text, "counts": []int64{1, 2}}})
	require.NoError(t, err)
	frame, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "capture-string"})
	require.NoError(t, err)
	defer frame.Abort()
	ops, changes := frame.Operations(), frame.Changes()
	require.Len(t, ops, 1)
	require.Len(t, changes, 1)
	a, b := ops[0].Node.Properties, changes[0].AfterNode.Properties
	require.Equal(t, text, b["text"])
	require.True(t, unsafe.StringData(a["text"].(string)) == unsafe.StringData(b["text"].(string)))
	a["counts"].([]int64)[0] = 0
	require.Equal(t, []int64{1, 2}, b["counts"])
}

func BenchmarkCaptureDecodedStrings(b *testing.B) {
	e := newTestMemoryEngine(b).BadgerEngine
	for _, sz := range []int{32, 32 << 10, 1 << 20} {
		before := strings.Repeat("p", sz)
		different := before[:sz-1] + "x"
		var body []byte
		require.NoError(b, e.withUpdate(b.Context(), updateRequest{}, func(t *badger.Txn) error {
			var err error
			body, err = e.encodeTokenizedProperties(t, "ns", map[string]any{"str": before, "rev": int64(3)})
			return err
		}))
		for _, tc := range []struct {
			name  string
			known map[string]any
		}{
			{"default", nil}, {"equal", map[string]any{"str": strings.Clone(before)}}, {"changed", map[string]any{"str": different}},
		} {
			b.Run(fmt.Sprintf("size_%d/%s", sz, tc.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					out, err := e.decodeWithKnownStrings(nil, "ns", body, nil, nil, nil, tc.known)
					if err != nil || out["str"] != before {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
