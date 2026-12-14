package storage

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixture "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestOrdinaryProjectionScan(t *testing.T) {
	b := newTestEngine(t)
	props := []string{"id", "boxed", "at", "hidden"}
	include := propertyProjectionSet(props)
	at := time.Date(2026, 12, 3, 4, 5, 6, 7, time.UTC)
	for _, node := range []*Node{
		{ID: "x:seed", Properties: map[string]any{"id": int64(1)}},
		{ID: "y:seed", Properties: map[string]any{"other": int64(1)}},
		{ID: "x:1", Labels: []string{"A"}, Properties: map[string]any{"id": 7, "at": at, "other": 64, "boxed": map[string]any{"x": []any{int64(-9), true, []byte("value")}}}},
		{ID: "y:1", Labels: []string{"B"}, Properties: map[string]any{"other": 99, "id": "value"}},
	} {
		_, err := b.CreateNode(t.Context(), node)
		require.NoError(t, err)
		b.cacheDeleteNode(node.ID, nodeCacheAllForms)
	}
	require.Equal(t, decoderToken(t, b, "x", "id"), decoderToken(t, b, "y", "other"))
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		var scan projectedNodeDecoder
		var first *Node
		for i, id := range []NodeID{"x:1", "x:1", "y:1", "x:1"} {
			item, err := txn.Get(nodeKey(id))
			if err != nil {
				return err
			}
			want, err := b.readProjectedNodeItemInTxn(txn, item, id, props, include, nodeBodyDetached)
			if err != nil {
				return err
			}
			got, err := b.readProjectedNodeItemWithScan(txn, item, id, props, include, nodeBodyDetached, &scan)
			if err != nil {
				return err
			}
			require.Equal(t, want, got)
			require.NotContains(t, got.Properties, "other")
			require.Equal(t, namespaceForNodeID(id), scan.namespace)
			require.NotEmpty(t, scan.bindings)
			require.Zero(t, scan.reader.Len())
			if i == 0 {
				first = got
				require.Equal(t, int64(7), got.Properties["id"])
				require.True(t, at.Equal(got.Properties["at"].(time.Time)))
				got.Properties["boxed"].(map[string]any)["x"].([]any)[2].([]byte)[0] = 'Z'
				got.Labels[0] = "changed"
			}
		}
		require.Equal(t, []byte("Zalue"), first.Properties["boxed"].(map[string]any)["x"].([]any)[2])
		return nil
	}))
}

// BenchmarkOrdinaryProjectionScan compares decoding an uncached stored
// item with and without scan-local bindings in the same pinned view.
func BenchmarkOrdinaryProjectionScan(t *testing.B) {
	b, err := fixture.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	props := []string{"s"}
	include := propertyProjectionSet(props)
	for _, fields := range []int{3, 24} {
		id := NodeID(fmt.Sprintf("bench:n%d", fields))
		values := map[string]any{"id": int64(1), "k": int64(2), "s": "s1"}
		for i := len(values); i < fields; i++ {
			values[fmt.Sprintf("more_%d", i)] = int64(i)
		}
		_, err := b.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"G"}, Properties: values})
		require.NoError(t, err)
		b.cacheDeleteNode(id, nodeCacheAllForms)
		require.NoError(t, b.withView(func(txn *badger.Txn) error {
			item, err := txn.Get(nodeKey(id))
			if err != nil {
				return err
			}
			for _, memo := range []bool{false, true} {
				t.Run(fmt.Sprintf("fields=%d/scan=%t", fields, memo), func(t *testing.B) {
					var scan *projectedNodeDecoder
					if memo {
						scan = &projectedNodeDecoder{}
					}
					t.ReportAllocs()
					for t.Loop() {
						n, err := b.readProjectedNodeItemWithScan(txn, item, id, props, include, nodeBodyDetached, scan)
						if err != nil || n == nil || len(n.Properties) != 1 || n.Properties["s"] != "s1" {
							t.Fatalf("incorrect projection: %v (%v)", n, err)
						}
					}
				})
			}
			return nil
		}))
	}
}

func TestOrdinaryProjectionScanErrorsMatchPointReader(t *testing.T) {
	b := newTestEngine(t)
	const id NodeID = "x:1"
	_, err := b.CreateNode(t.Context(), &Node{ID: id, Properties: map[string]any{"wanted": "keep", "excluded": true}})
	require.NoError(t, err)
	include := propertyProjectionSet([]string{"wanted"})
	wanted, excluded := decoderToken(t, b, "x", "wanted"), decoderToken(t, b, "x", "excluded")
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		scan := &projectedNodeDecoder{b: b, txn: txn, include: include}
		scan.useNamespace([]byte(id))
		for name, body := range map[string][]byte{
			"missing binding":        append(appendUvarint([]byte{1}, 99999), 0xc0),
			"invalid selected value": append(appendUvarint([]byte{1}, wanted), 0xc1),
			"invalid excluded value": append(appendUvarint([]byte{1}, excluded), 0xc1),
			"missing payload":        {0x01},
			"trailing bytes":         {0, 0x01},
			"truncated token":        {0x01, 0xff},
			"truncated count":        {0xff},
		} {
			_, want := b.decodeTokenizedPropertiesProjected(txn, "x", body, include)
			require.Error(t, want, name)
			_, got := b.decodeStoredPropertySelection(txn, "x", body, include, nil, nil, nil, scan)
			require.EqualError(t, got, want.Error(), name)
			var stored *storedBodyDecodeError
			require.ErrorAs(t, got, &stored, name)
			require.Zero(t, scan.reader.Len())
		}
		body := append(appendUvarint([]byte{1}, wanted), 0x07)
		got, err := b.decodeStoredPropertySelection(txn, "x", body, include, nil, nil, nil, scan)
		require.NoError(t, err)
		require.Equal(t, map[string]any{"wanted": int64(7)}, got)
		return nil
	}))
}

// The regular stored reader is the reference for both bytes and errors.
// Every field outside the common layout must still round-trip.
func TestOrdinaryProjectionScanMetadata(t *testing.T) {
	scan := &projectedNodeDecoder{}
	at := time.Date(2026, 12, 3, 4, 5, 6, 7, time.UTC)
	for _, original := range []*Node{
		{ID: "test:one", Labels: []string{"A", "B"}, CreatedAt: at, UpdatedAt: at.Add(time.Second)},
		{ID: "test:empty"},
		{ID: "test:vector", ChunkEmbeddings: [][]float32{{1, 2}}, EmbedMeta: map[string]any{"group": "A"}},
		{ID: "test:extra", Properties: map[string]any{"old": "legacy"}},
	} {
		body, err := encodeValue(original)
		require.NoError(t, err)
		check := func(data []byte) {
			var want, got Node
			wantErr := decodeValue(data, &want)
			gotErr := scan.decodeMetadata(data, &got)
			if wantErr != nil {
				require.EqualError(t, gotErr, wantErr.Error())
			} else {
				require.NoError(t, gotErr)
				require.Equal(t, want, got)
			}
			require.Zero(t, scan.reader.Len())
		}
		for n := 0; n < len(body); n++ {
			check(body[:n])
		}
		check(body)
		// Valid but unfamiliar keys with the same framing must take the
		// regular metadata decoder, including after a partially read row.
		for _, key := range []string{"Labels", "Properties", "UpdatedAt"} {
			other := bytes.Clone(body)
			if i := bytes.Index(other, []byte(key)); i >= 0 {
				other[i] = 'X'
				check(other)
			}
		}
		check(body)
	}
}
