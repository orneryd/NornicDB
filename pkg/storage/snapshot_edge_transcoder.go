package storage

// Snapshot Edge encoder convergence author: Claude (storage-format-owners lane), 30 October 2026.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"

	"github.com/dgraph-io/badger/v4"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

type snapshotRawProperty struct {
	name  string
	value []byte
}

// snapshotEdgeTranscoder belongs to one snapshot stream. Values borrow the
// Badger item only until writeBody returns; scratch never crosses a callback.
type snapshotEdgeTranscoder struct {
	edge       Edge
	reader     bytes.Reader
	decoder    *msgpack.Decoder
	properties []snapshotRawProperty
}

// snapshotEdgeBodyWriter is the one snapshot record body consumer: it lets the
// stored body transcoder write the record, or asks for the strict reader by
// returning false. The transcoder belongs to one stream, as before.
func snapshotEdgeBodyWriter(b *BadgerEngine, transcoder *snapshotEdgeTranscoder, ids *NamespacedEngine, write func(byte, any) error) storedEdgeBodyVisitor {
	return func(txn *badger.Txn, id EdgeID, data []byte) (bool, error) {
		return transcoder.writeBody(b, txn, id, data, ids, write)
	}
}

// writeBody expands the V2 header and dictionary names, copying property bytes
// only when the strict property reader would reproduce them exactly. Complex
// values whose normalization has not been proved are decoded instead; both
// reach the same encodeSnapshotEdge.
//
// txn is the read view the body came from. A snapshot's serialization runs with
// the file writer unlocked, so the current dictionaries may no longer hold the
// bindings the body stored: every name is resolved through readStoredBinding,
// the canonical physical-view read, exactly as the strict decoder does.
func (t *snapshotEdgeTranscoder) writeBody(b *BadgerEngine, txn *badger.Txn, id EdgeID, body []byte, ids *NamespacedEngine, write func(byte, any) error) (bool, error) {
	namespace := namespaceForEdgeID(id)
	edge := &t.edge
	start, end, offset, err := decodeEdgeCompactHeaderInto(body, edgeFormatCompactV2, edge)
	if err != nil {
		return false, err
	}
	startNode, ok, err := b.readStoredBinding(txn, storedBinding{kind: nodeIdentityBinding, number: start})
	if err != nil {
		return false, err
	}
	if !ok {
		return false, fmt.Errorf("compact edge: start numID %d not in dict", start)
	}
	endNode, ok, err := b.readStoredBinding(txn, storedBinding{kind: nodeIdentityBinding, number: end})
	if err != nil {
		return false, err
	}
	if !ok {
		return false, fmt.Errorf("compact edge: end numID %d not in dict", end)
	}
	edge.ID = id
	edge.StartNode, edge.EndNode = NodeID(startNode), NodeID(endNode)
	t.properties = t.properties[:0]
	defer func() {
		clear(t.properties)
		t.reader.Reset(nil)
	}()
	data := body[offset:]
	if len(data) != 0 {
		count, n, err := readUvarint(data)
		if err != nil {
			return false, err
		}
		t.reader.Reset(data[n:])
		if t.decoder == nil {
			t.decoder = msgpack.NewDecoder(&t.reader)
		} else {
			t.decoder.Reset(&t.reader)
		}
		for i := uint64(0); i < count; i++ {
			token, err := binary.ReadUvarint(&t.reader)
			if err != nil {
				return false, err
			}
			name, found, err := b.readStoredBinding(txn, storedBinding{kind: propertyNameBinding, namespace: namespace, number: token})
			if err != nil {
				return false, err
			}
			if !found {
				return false, fmt.Errorf("property key id %d not in dictionary for namespace %q", token, namespace)
			}
			pos := len(data) - t.reader.Len()
			if err := t.decoder.Skip(); err != nil {
				return false, err
			}
			value := data[pos : len(data)-t.reader.Len()]
			if !snapshotValueIdentity(value) {
				return false, nil
			}
			t.properties = append(t.properties, snapshotRawProperty{name, value})
		}
		if t.reader.Len() != 0 {
			return false, fmt.Errorf("decoding tokenized properties: %d trailing bytes", t.reader.Len())
		}
	}
	slices.SortFunc(t.properties, func(a, b snapshotRawProperty) int { return strings.Compare(a.name, b.name) })
	for i := 1; i < len(t.properties); i++ {
		// The ordinary map reader retains only the last duplicate key.
		if t.properties[i-1].name == t.properties[i].name {
			return false, nil
		}
	}
	if ids != nil {
		// The transcoder already owns this image.
		ids.toUserEdge(edge, edge)
	}
	return true, write(streamSnapshotEdge, t)
}

// snapshotPropertyWriter writes the Properties value of one snapshot Edge
// record: the stored body's raw values (*snapshotEdgeTranscoder) or a decoded
// map (snapshotDecodedProperties). Both are pointer-shaped, so neither boxes.
type snapshotPropertyWriter interface {
	writeSnapshotProperties(enc *msgpack.Encoder) error
}

// writeSnapshotProperties copies the name-sorted raw values that writeBody
// proved the decoded writer would reproduce exactly.
func (t *snapshotEdgeTranscoder) writeSnapshotProperties(enc *msgpack.Encoder) error {
	if err := enc.EncodeMapLen(len(t.properties)); err != nil {
		return err
	}
	for _, prop := range t.properties {
		if err := enc.EncodeString(prop.name); err != nil {
			return err
		}
		if _, err := enc.Writer().Write(prop.value); err != nil {
			return err
		}
	}
	return nil
}

// snapshotDecodedProperties writes a decoded property map exactly as the
// reflected map encoder does with sorted keys: nil as nil, values by Encode.
type snapshotDecodedProperties map[string]any

func (p snapshotDecodedProperties) writeSnapshotProperties(enc *msgpack.Encoder) error {
	return enc.EncodeMapSorted(p)
}

// encodeSnapshotEdge is the one encoder of the snapshot Edge record and its one
// field inventory. Its fields and order are msgpack's reflected Edge map, which
// earlier snapshots wrote (Database is msgpack:"-"); the differential tests
// compare complete frames with that reflected encoding. The caller sets sorted
// map keys, so nested maps in decoded values encode as they always did.
func encodeSnapshotEdge(enc *msgpack.Encoder, edge *Edge, properties snapshotPropertyWriter) error {
	if err := enc.EncodeMapLen(10); err != nil {
		return err
	}
	for _, field := range [...]struct{ name, value string }{
		{"ID", string(edge.ID)}, {"StartNode", string(edge.StartNode)},
		{"EndNode", string(edge.EndNode)}, {"Type", edge.Type},
	} {
		if err := enc.EncodeString(field.name); err != nil {
			return err
		}
		if err := enc.EncodeString(field.value); err != nil {
			return err
		}
	}
	if err := enc.EncodeString("Properties"); err != nil {
		return err
	}
	if err := properties.writeSnapshotProperties(enc); err != nil {
		return err
	}
	if err := enc.EncodeString("CreatedAt"); err != nil {
		return err
	}
	if err := enc.EncodeTime(edge.CreatedAt); err != nil {
		return err
	}
	if err := enc.EncodeString("UpdatedAt"); err != nil {
		return err
	}
	if err := enc.EncodeTime(edge.UpdatedAt); err != nil {
		return err
	}
	if err := enc.EncodeString("Confidence"); err != nil {
		return err
	}
	if err := enc.EncodeFloat64(edge.Confidence); err != nil {
		return err
	}
	if err := enc.EncodeString("AutoGenerated"); err != nil {
		return err
	}
	if err := enc.EncodeBool(edge.AutoGenerated); err != nil {
		return err
	}
	if err := enc.EncodeString("VisibilitySuppressed"); err != nil {
		return err
	}
	return enc.EncodeBool(edge.VisibilitySuppressed)
}

// snapshotValueIdentity is deliberately narrower than the supported property
// domain. In particular narrow integers widen to int64,
// maps change key order, and extension decoders may normalize their payloads.
// The fallback owns all those cases; this predicate never changes a value.
func snapshotValueIdentity(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	code := raw[0]
	if msgpcode.IsFixedArray(code) || code == msgpcode.Array16 || code == msgpcode.Array32 {
		// Only scalar arrays: excluding narrow ints also covers mixed arrays
		// whose signed/unsigned prefix the strict reader widens before a mix.
		count, offset := 0, 1
		switch code {
		case msgpcode.Array16:
			if len(raw) < 3 {
				return false
			}
			count, offset = int(binary.BigEndian.Uint16(raw[1:])), 3
			if count < 16 {
				return false
			}
		case msgpcode.Array32:
			if len(raw) < 5 {
				return false
			}
			count, offset = int(binary.BigEndian.Uint32(raw[1:])), 5
			if count <= 65535 {
				return false
			}
		default:
			count = int(code & 15)
		}
		for i := 0; i < count; i++ {
			if offset >= len(raw) {
				return false
			}
			c := raw[offset]
			if (isSignedIntegerCode(c) && c != msgpcode.Int64) || (isUnsignedIntegerCode(c) && c != msgpcode.Uint64) {
				return false
			}
			n := snapshotScalarIdentitySize(raw[offset:])
			if n == 0 {
				return false
			}
			// The general array encoder widens float32 through float64, which
			// quiets signaling NaNs. Leave those arrays to that encoder. A
			// standalone float32 is written directly and keeps its bits.
			if c == msgpcode.Float {
				magnitude := binary.BigEndian.Uint32(raw[offset+1:]) & 0x7fffffff
				if magnitude > 0x7f800000 && magnitude < 0x7fc00000 {
					return false
				}
			}
			offset += n
		}
		return offset == len(raw)
	}
	return snapshotScalarIdentitySize(raw) == len(raw)
}

func snapshotScalarIdentitySize(raw []byte) int {
	if len(raw) == 0 {
		return 0
	}
	c, size := raw[0], 0
	switch {
	case c == msgpcode.Nil || c == msgpcode.False || c == msgpcode.True:
		size = 1
	case c == msgpcode.Float:
		size = 5
	case c == msgpcode.Uint64:
		if len(raw) < 9 || binary.BigEndian.Uint64(raw[1:]) <= uint64(1<<63-1) {
			return 0
		}
		size = 9
	case c == msgpcode.Int64 || c == msgpcode.Double:
		size = 9
	case c >= msgpcode.FixedStrLow && c <= msgpcode.FixedStrHigh:
		size = 1 + int(c&31)
	case c == msgpcode.Str8 || c == msgpcode.Bin8:
		if len(raw) < 2 {
			return 0
		}
		n := int(raw[1])
		if c == msgpcode.Str8 && n < 32 {
			return 0
		}
		size = 2 + n
	case c == msgpcode.Str16 || c == msgpcode.Bin16:
		if len(raw) < 3 {
			return 0
		}
		n := int(binary.BigEndian.Uint16(raw[1:]))
		if n <= 255 {
			return 0
		}
		size = 3 + n
	case c == msgpcode.Str32 || c == msgpcode.Bin32:
		if len(raw) < 5 {
			return 0
		}
		n := int(binary.BigEndian.Uint32(raw[1:]))
		if n <= 65535 {
			return 0
		}
		size = 5 + n
	default:
		return 0
	}
	if size > len(raw) {
		return 0
	}
	return size
}
