package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// virtualOriginLegacyRuntimeMetadata is the runtime metadata layout without
// Virtual. NodeRuntimeMetadata is an interned immutable map key, so adding a
// bool must fit its existing padding instead of enlarging every metadata record.
type virtualOriginLegacyRuntimeMetadata struct {
	Database                   string
	EmbeddingsStoredSeparately bool
	VisibilitySuppressed       bool
}

func setNodeVirtualOrigin(node *Node, virtual bool) {
	metadata := node.RuntimeMetadata()
	metadata.Virtual = virtual
	node.SetRuntimeMetadata(metadata)
}

func virtualOriginNodeTwin() (plain, virtual *Node) {
	at := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	plain = &Node{
		ID:         "test:n",
		Labels:     []string{"Doc"},
		Properties: map[string]any{"name": "x"},
		CreatedAt:  at,
		UpdatedAt:  at.Add(time.Second),
	}
	metadata := plain.RuntimeMetadata()
	metadata.Database = "test"
	plain.SetRuntimeMetadata(metadata)
	virtual = CopyNode(plain)
	setNodeVirtualOrigin(virtual, true)
	return plain, virtual
}

func virtualOriginEdgeTwin() (plain, virtual *Edge) {
	at := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	plain = &Edge{
		Database:   "test",
		ID:         "test:e",
		StartNode:  "test:a",
		EndNode:    "test:b",
		Type:       "LINK",
		Properties: map[string]any{"name": "LINK"},
		CreatedAt:  at,
		UpdatedAt:  at.Add(time.Second),
		Confidence: 0.5,
	}
	virtual = CopyEdge(plain)
	virtual.MarkVirtual()
	return plain, virtual
}

func encodeVirtualOriginWireMsgpack(t *testing.T, value any) []byte {
	t.Helper()
	var buffer bytes.Buffer
	encoder := msgpack.NewEncoder(&buffer)
	encoder.SetSortMapKeys(true)
	require.NoError(t, encoder.Encode(value))
	return append([]byte(nil), buffer.Bytes()...)
}

func virtualOriginWireMapKeys(t *testing.T, data []byte) []string {
	t.Helper()
	decoder := msgpack.NewDecoder(bytes.NewReader(data))
	count, err := decoder.DecodeMapLen()
	require.NoError(t, err)
	require.GreaterOrEqual(t, count, 0)
	keys := make([]string, 0, count)
	for range count {
		key, err := decoder.DecodeString()
		require.NoError(t, err)
		keys = append(keys, key)
		require.NoError(t, decoder.Skip())
	}
	return keys
}

func requireVirtualOriginJSONKeys(t *testing.T, data []byte, expected ...string) {
	t.Helper()
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &fields))
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	require.Len(t, keys, len(expected))
	require.ElementsMatch(t, expected, keys)
}

func requireNonVirtualNodeImages(t *testing.T, engine *BadgerEngine, id NodeID) *Node {
	t.Helper()
	visible, err := engine.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.False(t, visible.IsVirtual(), "visible read of stored node %s carries no virtual origin", id)
	stored, err := engine.GetStoredNode(t.Context(), id)
	require.NoError(t, err)
	require.False(t, stored.IsVirtual(), "stored read of node %s carries no virtual origin", id)
	return visible
}

func requireNonVirtualEdgeImages(t *testing.T, engine *BadgerEngine, id EdgeID) *Edge {
	t.Helper()
	visible, err := engine.GetEdge(t.Context(), id)
	require.NoError(t, err)
	require.False(t, visible.IsVirtual(), "visible read of stored edge %s carries no virtual origin", id)
	stored, err := engine.GetStoredEdge(t.Context(), id)
	require.NoError(t, err)
	require.False(t, stored.IsVirtual(), "stored read of edge %s carries no virtual origin", id)
	return visible
}

func TestVirtualOriginCopyRetention(t *testing.T) {
	t.Run("node copies retain independent origin", func(t *testing.T) {
		source := &Node{
			ID:         "test:node",
			Labels:     []string{"Doc"},
			Properties: map[string]any{"name": "p"},
		}
		copy := CopyNode(source)
		require.False(t, copy.IsVirtual())
		setNodeVirtualOrigin(copy, true)
		require.True(t, copy.IsVirtual())
		require.False(t, source.IsVirtual(), "marking a copy must not rewrite its source")

		setNodeVirtualOrigin(source, true)
		require.True(t, source.IsVirtual())
		setNodeVirtualOrigin(copy, false)
		require.False(t, copy.IsVirtual())
		require.True(t, source.IsVirtual(), "clearing a copy must not clear its independent source")

		virtualCopy := CopyNode(source)
		require.True(t, virtualCopy.IsVirtual(), "CopyNode retains the source's virtual origin")
		setNodeVirtualOrigin(virtualCopy, false)
		require.False(t, virtualCopy.IsVirtual())
		require.True(t, source.IsVirtual())
	})

	t.Run("edge copies retain independent origin", func(t *testing.T) {
		source := &Edge{
			ID:         "test:edge",
			StartNode:  "test:a",
			EndNode:    "test:b",
			Type:       "LINK",
			Properties: map[string]any{"name": "L"},
		}
		beforeMark := CopyEdge(source)
		source.MarkVirtual()
		require.True(t, source.IsVirtual())
		require.False(t, beforeMark.IsVirtual(), "an existing copy keeps the origin it copied")

		copy := CopyEdge(source)
		require.NotSame(t, source, copy)
		require.True(t, copy.IsVirtual(), "CopyEdge retains the source's virtual origin")
		copy.Properties["name"] = "changed"
		require.Equal(t, "L", source.Properties["name"])
	})
}

func TestVirtualOriginExcludedFromWireFormat(t *testing.T) {
	t.Run("node JSON excludes origin and keeps identical bytes", func(t *testing.T) {
		plain, virtual := virtualOriginNodeTwin()
		plainJSON, err := json.Marshal(plain)
		require.NoError(t, err)
		virtualJSON, err := json.Marshal(virtual)
		require.NoError(t, err)
		require.Equal(t, plainJSON, virtualJSON)
		require.NotContains(t, strings.ToLower(string(virtualJSON)), "virtual")
		requireVirtualOriginJSONKeys(t, virtualJSON, "id", "labels", "properties")

		plainNeo4j, err := plain.MarshalNeo4jJSON()
		require.NoError(t, err)
		virtualNeo4j, err := virtual.MarshalNeo4jJSON()
		require.NoError(t, err)
		require.Equal(t, plainNeo4j, virtualNeo4j)
		require.NotContains(t, strings.ToLower(string(virtualNeo4j)), "virtual")
	})

	t.Run("node msgpack and storage wire exclude origin", func(t *testing.T) {
		plain, virtual := virtualOriginNodeTwin()
		plainBytes := encodeVirtualOriginWireMsgpack(t, plain)
		virtualBytes := encodeVirtualOriginWireMsgpack(t, virtual)
		require.Equal(t, plainBytes, virtualBytes)
		require.Equal(t, []string{
			"ID", "Labels", "Properties", "CreatedAt", "UpdatedAt",
			"NamedEmbeddings", "ChunkEmbeddings", "EmbedMeta",
			"EmbeddingsStoredSeparately", "VisibilitySuppressed",
		}, virtualOriginWireMapKeys(t, virtualBytes))

		var decoded Node
		require.NoError(t, msgpack.Unmarshal(virtualBytes, &decoded))
		require.False(t, decoded.IsVirtual(), "stored wire cannot restore virtual origin")

		plainStorage, err := encodeValue(plain)
		require.NoError(t, err)
		virtualStorage, err := encodeValue(virtual)
		require.NoError(t, err)
		require.Equal(t, plainStorage, virtualStorage)
		var storageDecoded Node
		require.NoError(t, decodeValue(virtualStorage, &storageDecoded))
		require.False(t, storageDecoded.IsVirtual())
	})

	t.Run("edge JSON and msgpack exclude origin", func(t *testing.T) {
		plain, virtual := virtualOriginEdgeTwin()
		plainJSON, err := json.Marshal(plain)
		require.NoError(t, err)
		virtualJSON, err := json.Marshal(virtual)
		require.NoError(t, err)
		require.Equal(t, plainJSON, virtualJSON)
		require.NotContains(t, strings.ToLower(string(virtualJSON)), "virtual")
		requireVirtualOriginJSONKeys(t, virtualJSON, "id", "startNode", "endNode", "type", "properties")

		plainBytes := encodeVirtualOriginWireMsgpack(t, plain)
		virtualBytes := encodeVirtualOriginWireMsgpack(t, virtual)
		require.Equal(t, plainBytes, virtualBytes)
		require.ElementsMatch(t, []string{
			"ID", "StartNode", "EndNode", "Type", "Properties",
			"CreatedAt", "UpdatedAt", "Confidence", "AutoGenerated", "VisibilitySuppressed",
		}, virtualOriginWireMapKeys(t, virtualBytes))
		require.Len(t, virtualOriginWireMapKeys(t, virtualBytes), 10)

		var decoded Edge
		require.NoError(t, msgpack.Unmarshal(virtualBytes, &decoded))
		require.False(t, decoded.IsVirtual(), "stored wire cannot restore virtual origin")
	})

	t.Run("engine codecs emit identical bytes and strip origin", func(t *testing.T) {
		engine := newTestEngine(t)
		at := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
		plainNode := &Node{ID: "test:n", Labels: []string{"Doc"}, CreatedAt: at, UpdatedAt: at.Add(time.Second)}
		virtualNode := &Node{ID: "test:n", Labels: []string{"Doc"}, CreatedAt: at, UpdatedAt: at.Add(time.Second)}
		setNodeVirtualOrigin(virtualNode, true)
		plainEdge := &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "LINK", CreatedAt: at, UpdatedAt: at.Add(time.Second)}
		virtualEdge := CopyEdge(plainEdge)
		virtualEdge.MarkVirtual()
		require.True(t, virtualNode.IsVirtual())
		require.True(t, virtualEdge.IsVirtual())

		var plainNodeBody, virtualNodeBody, plainEdgeBody, virtualEdgeBody []byte
		require.NoError(t, engine.withUpdate(context.Background(), updateRequest{}, func(txn *badger.Txn) error {
			var err error
			virtualNodeBody, _, err = engine.encodeNodeInTxn(txn, "test", virtualNode)
			if err != nil {
				return err
			}
			plainNodeBody, _, err = engine.encodeNodeInTxn(txn, "test", plainNode)
			if err != nil {
				return err
			}
			virtualEdgeBody, err = engine.encodeEdgeInTxn(txn, "test", virtualEdge)
			if err != nil {
				return err
			}
			plainEdgeBody, err = engine.encodeEdgeInTxn(txn, "test", plainEdge)
			if err != nil {
				return err
			}
			_ = engine.propKeyDict.flushTxnCounters(txn)
			_, _ = engine.idDict.flushTxnCounters(txn)
			return nil
		}))

		require.Equal(t, plainNodeBody, virtualNodeBody, "node body format must not change for virtual origin")
		require.Equal(t, plainEdgeBody, virtualEdgeBody, "edge body format must not change for virtual origin")
		require.False(t, virtualNode.IsVirtual(), "successful physical node encoding promotes the image")
		require.False(t, virtualEdge.IsVirtual(), "successful physical edge encoding promotes the image")

		decodedNode, err := engine.decodeNodeProjected(nil, "test", virtualNodeBody, nil)
		require.NoError(t, err)
		require.False(t, decodedNode.IsVirtual())
		decodedEdge, err := engine.decodeEdgeBodyWithID(nil, "test", virtualEdgeBody, plainEdge.ID)
		require.NoError(t, err)
		require.False(t, decodedEdge.IsVirtual())
	})
}

func TestVirtualOriginFitsExistingMetadataAndHeaderLayout(t *testing.T) {
	require.Equal(t, unsafe.Sizeof(virtualOriginLegacyRuntimeMetadata{}), unsafe.Sizeof(NodeRuntimeMetadata{}),
		"Virtual must fit existing NodeRuntimeMetadata padding")

	at := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	plain := &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "LINK", CreatedAt: at, UpdatedAt: at.Add(time.Second)}
	virtual := CopyEdge(plain)
	virtual.MarkVirtual()
	plainHeader := encodeEdgeCompactHeader(edgeFormatCompactV2, plain, 1, 2, 0)
	virtualHeader := encodeEdgeCompactHeader(edgeFormatCompactV2, virtual, 1, 2, 0)
	require.Equal(t, plainHeader, virtualHeader, "virtual marker must not change compact edge header bytes")
	const compactEdgeFixedPrefix = 1 + 1 + 8 + 8 + 8 + 8 + 8 // format, flags, start, end, created, updated, confidence
	require.Equal(t, compactEdgeFixedPrefix+1+len(plain.Type), len(plainHeader), "compact header keeps its fixed prefix and type payload")
}

func TestPhysicalWritesPromoteVirtualOrigin(t *testing.T) {
	t.Run("direct node create and update", func(t *testing.T) {
		cases := []struct {
			name     string
			initial  map[string]any
			updated  map[string]any
			property string
			value    any
		}{
			{
				name:     "scalar fast path",
				initial:  map[string]any{"name": "first"},
				updated:  map[string]any{"name": "updated"},
				property: "name",
				value:    "updated",
			},
			{
				name:     "decoded body path",
				initial:  map[string]any{"nested": []any{int64(1), int64(2)}},
				updated:  map[string]any{"nested": []any{int64(3), int64(4)}},
				property: "nested",
				value:    []int64{3, 4},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				engine := newTestEngine(t)
				node := &Node{ID: "test:n", Labels: []string{"Doc"}, Properties: tc.initial}
				setNodeVirtualOrigin(node, true)
				queryCopy := CopyNode(node)
				require.True(t, node.IsVirtual())
				require.True(t, queryCopy.IsVirtual())

				_, err := engine.CreateNode(t.Context(), node)
				require.NoError(t, err)
				require.False(t, node.IsVirtual(), "successful physical create promotes the encoded image")
				require.True(t, queryCopy.IsVirtual(), "a detached query copy retains its virtual origin")
				requireNonVirtualNodeImages(t, engine, "test:n")

				update := CopyNode(node)
				update.Properties = tc.updated
				setNodeVirtualOrigin(update, true)
				updateCopy := CopyNode(update)
				require.True(t, update.IsVirtual())
				require.True(t, updateCopy.IsVirtual())
				require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: update}))
				require.False(t, update.IsVirtual(), "successful physical update promotes the encoded image")
				require.True(t, updateCopy.IsVirtual(), "a detached query copy retains its virtual origin")
				stored := requireNonVirtualNodeImages(t, engine, "test:n")
				require.Equal(t, tc.value, stored.Properties[tc.property])
			})
		}
	})

	t.Run("direct edge create and update", func(t *testing.T) {
		cases := []struct {
			name     string
			initial  map[string]any
			updated  map[string]any
			property string
			value    any
		}{
			{
				name:     "scalar fast path",
				initial:  map[string]any{"weight": int64(1)},
				updated:  map[string]any{"weight": int64(2)},
				property: "weight",
				value:    int64(2),
			},
			{
				name:     "decoded body path",
				initial:  map[string]any{"list": []any{int64(1), int64(2)}},
				updated:  map[string]any{"list": []any{int64(3), int64(4)}},
				property: "list",
				value:    []int64{3, 4},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				engine := newTestEngine(t)
				for _, id := range []NodeID{"test:a", "test:b"} {
					_, err := engine.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}})
					require.NoError(t, err)
				}
				edge := &Edge{
					ID:         "test:e",
					StartNode:  "test:a",
					EndNode:    "test:b",
					Type:       "LINK",
					Properties: tc.initial,
				}
				edge.MarkVirtual()
				queryCopy := CopyEdge(edge)
				require.True(t, edge.IsVirtual())
				require.True(t, queryCopy.IsVirtual())

				require.NoError(t, engine.CreateEdge(t.Context(), edge))
				require.False(t, edge.IsVirtual(), "successful physical create promotes the encoded edge")
				require.True(t, queryCopy.IsVirtual(), "a detached query edge copy retains its virtual origin")
				requireNonVirtualEdgeImages(t, engine, "test:e")

				update := CopyEdge(edge)
				update.Properties = tc.updated
				update.MarkVirtual()
				updateCopy := CopyEdge(update)
				require.True(t, update.IsVirtual())
				require.True(t, updateCopy.IsVirtual())
				require.NoError(t, engine.UpdateEdge(t.Context(), EdgeUpdateRequest{After: update}))
				require.False(t, update.IsVirtual(), "successful physical update promotes the encoded edge")
				require.True(t, updateCopy.IsVirtual(), "a detached query edge copy retains its virtual origin")
				stored := requireNonVirtualEdgeImages(t, engine, "test:e")
				require.Equal(t, tc.value, stored.Properties[tc.property])
			})
		}
	})

	t.Run("manual drain writebehind create and update", func(t *testing.T) {
		engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
		require.NotNil(t, engine.writeBehind)

		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			for _, id := range []NodeID{"test:a", "test:b"} {
				if _, err := tx.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"name": string(id)}}); err != nil {
					return err
				}
			}
			return nil
		})

		created := &Node{ID: "test:n", Labels: []string{"Doc"}, Properties: map[string]any{"name": "first"}}
		setNodeVirtualOrigin(created, true)
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			_, err := tx.CreateNode(t.Context(), created)
			return err
		})
		require.False(t, created.IsVirtual(), "buffered physical create promotes the staged node image")
		require.Greater(t, engine.writeBehind.PendingOps(), 0, "writes stay buffered before the manual drain")
		requireNonVirtualNodeImages(t, engine, "test:n")

		updated := &Node{ID: "test:n", Labels: []string{"Doc"}, Properties: map[string]any{"name": "updated"}}
		setNodeVirtualOrigin(updated, true)
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			return tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: updated, Policy: ClientNodeEdits})
		})
		require.False(t, updated.IsVirtual(), "buffered physical update promotes the staged node image")
		require.Equal(t, "updated", requireNonVirtualNodeImages(t, engine, "test:n").Properties["name"])

		edge := &Edge{
			ID:         "test:e",
			StartNode:  "test:a",
			EndNode:    "test:b",
			Type:       "LINK",
			Properties: map[string]any{"name": "LINK"},
		}
		edge.MarkVirtual()
		queryCopy := CopyEdge(edge)
		require.True(t, queryCopy.IsVirtual())
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			return tx.CreateEdge(t.Context(), edge)
		})
		require.False(t, edge.IsVirtual(), "buffered physical edge create promotes the staged edge")
		require.True(t, queryCopy.IsVirtual(), "a detached query edge copy retains its virtual origin")
		requireNonVirtualEdgeImages(t, engine, "test:e")

		edgeUpdate := &Edge{
			ID:         "test:e",
			StartNode:  "test:a",
			EndNode:    "test:b",
			Type:       "LINK",
			Properties: map[string]any{"name": "LINK2"},
		}
		edgeUpdate.MarkVirtual()
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			return tx.UpdateEdge(t.Context(), EdgeUpdateRequest{After: edgeUpdate})
		})
		require.False(t, edgeUpdate.IsVirtual(), "buffered physical edge update promotes the staged edge")
		require.Equal(t, "LINK2", requireNonVirtualEdgeImages(t, engine, "test:e").Properties["name"])

		require.NoError(t, engine.FlushWriteBehind(context.Background()))
		require.Zero(t, engine.writeBehind.PendingOps())
		engine.invalidateCachesAfterRestore()
		require.Equal(t, "updated", requireNonVirtualNodeImages(t, engine, "test:n").Properties["name"])
		require.Equal(t, "LINK2", requireNonVirtualEdgeImages(t, engine, "test:e").Properties["name"])
	})
}

func TestFailedPhysicalEncodeRetainsVirtualOrigin(t *testing.T) {
	invalidProperties := func() map[string]any {
		return map[string]any{"unsupported": make(chan int)}
	}

	t.Run("node create and update", func(t *testing.T) {
		engine := newTestEngine(t)
		node := &Node{ID: "test:bad", Labels: []string{"Doc"}, Properties: invalidProperties()}
		setNodeVirtualOrigin(node, true)
		_, err := engine.CreateNode(t.Context(), node)
		require.Error(t, err)
		require.True(t, node.IsVirtual(), "failed physical node create retains virtual origin")

		_, err = engine.CreateNode(t.Context(), &Node{ID: "test:existing", Labels: []string{"Doc"}, Properties: map[string]any{"name": "x"}})
		require.NoError(t, err)
		update := &Node{ID: "test:existing", Labels: []string{"Doc"}, Properties: invalidProperties()}
		setNodeVirtualOrigin(update, true)
		err = engine.UpdateNode(t.Context(), NodeUpdateRequest{After: update})
		require.Error(t, err)
		require.True(t, update.IsVirtual(), "failed physical node update retains virtual origin")
	})

	t.Run("edge create and update", func(t *testing.T) {
		engine := newTestEngine(t)
		for _, id := range []NodeID{"test:a", "test:b"} {
			_, err := engine.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}})
			require.NoError(t, err)
		}
		edge := &Edge{ID: "test:bad", StartNode: "test:a", EndNode: "test:b", Type: "LINK", Properties: invalidProperties()}
		edge.MarkVirtual()
		err := engine.CreateEdge(t.Context(), edge)
		require.Error(t, err)
		require.True(t, edge.IsVirtual(), "failed physical edge create retains virtual origin")

		require.NoError(t, engine.CreateEdge(t.Context(), &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "LINK", Properties: map[string]any{"name": "LINK"}}))
		update := &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "LINK", Properties: invalidProperties()}
		update.MarkVirtual()
		err = engine.UpdateEdge(t.Context(), EdgeUpdateRequest{After: update})
		require.Error(t, err)
		require.True(t, update.IsVirtual(), "failed physical edge update retains virtual origin")
	})
}

func TestVirtualOriginDeferredEmptyEdgePromotion(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		t.Run(map[bool]string{false: "durable", true: "manual drain"}[buffered], func(t *testing.T) {
			var engine *BadgerEngine
			if buffered {
				engine = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
			} else {
				engine = newTestEngine(t)
			}
			for _, id := range []NodeID{"test:a", "test:b"} {
				_, err := engine.CreateNode(t.Context(), &Node{ID: id})
				require.NoError(t, err)
			}
			tx := beginAdjacencyTransaction(t, engine, false)
			edge := &Edge{ID: "test:empty", StartNode: "test:a", EndNode: "test:b", Type: "LINK"}
			edge.MarkVirtual()
			queryCopy := CopyEdge(edge)
			require.NoError(t, tx.CreateEdge(t.Context(), edge))
			require.Contains(t, tx.deferredEdgeWrites, edge.ID, "exercise the property-free deferred encoder")
			require.False(t, edge.IsVirtual(), "accepted stored creation promotes the caller image")
			pending, err := tx.GetEdge(t.Context(), edge.ID)
			require.NoError(t, err)
			require.False(t, pending.IsVirtual(), "pending reads are stored entity images")
			require.True(t, queryCopy.IsVirtual(), "the detached pre-write query copy remains computed")
			require.NoError(t, tx.Commit())
			requireNonVirtualEdgeImages(t, engine, edge.ID)
			if buffered {
				require.NoError(t, engine.FlushWriteBehind(t.Context()))
				engine.invalidateCachesAfterRestore()
				requireNonVirtualEdgeImages(t, engine, edge.ID)
			}
		})
	}
}
