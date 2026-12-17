package storage

import (
	"bytes"
	"io"

	"github.com/tinylib/msgp/msgp"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// EncodeMsgpack preserves the stored node map independently of its in-memory
// runtime representation. Keys, value types and field order match the existing
// reflected Node codec; query provenance and embedding identity are not stored.
func (node Node) EncodeMsgpack(enc *msgpack.Encoder) error {
	metadata := node.RuntimeMetadata()
	if err := enc.EncodeMapLen(10); err != nil {
		return err
	}
	if err := enc.EncodeString("ID"); err != nil {
		return err
	}
	if err := enc.EncodeString(string(node.ID)); err != nil {
		return err
	}
	if err := enc.EncodeString("Labels"); err != nil {
		return err
	}
	if err := enc.Encode(node.Labels); err != nil {
		return err
	}
	if err := enc.EncodeString("Properties"); err != nil {
		return err
	}
	if err := enc.Encode(node.Properties); err != nil {
		return err
	}
	if err := enc.EncodeString("CreatedAt"); err != nil {
		return err
	}
	if err := enc.EncodeTime(node.CreatedAt); err != nil {
		return err
	}
	if err := enc.EncodeString("UpdatedAt"); err != nil {
		return err
	}
	if err := enc.EncodeTime(node.UpdatedAt); err != nil {
		return err
	}
	if err := enc.EncodeString("NamedEmbeddings"); err != nil {
		return err
	}
	if err := enc.Encode(node.NamedEmbeddings); err != nil {
		return err
	}
	if err := enc.EncodeString("ChunkEmbeddings"); err != nil {
		return err
	}
	if err := enc.Encode(node.ChunkEmbeddings); err != nil {
		return err
	}
	if err := enc.EncodeString("EmbedMeta"); err != nil {
		return err
	}
	if err := enc.Encode(node.EmbedMeta); err != nil {
		return err
	}
	if err := enc.EncodeString("EmbeddingsStoredSeparately"); err != nil {
		return err
	}
	if err := enc.EncodeBool(metadata.EmbeddingsStoredSeparately); err != nil {
		return err
	}
	if err := enc.EncodeString("VisibilitySuppressed"); err != nil {
		return err
	}
	if err := enc.EncodeBool(metadata.VisibilitySuppressed); err != nil {
		return err
	}
	return nil
}

// DecodeMsgpack reads the unchanged stored node map, including historical maps
// with absent flags or extra fields. Existing runtime identity is not decoded.
func (node *Node) DecodeMsgpack(dec *msgpack.Decoder) error {
	count, err := dec.DecodeMapLen()
	if err != nil {
		return err
	}
	if count == -1 {
		*node = Node{}
		return nil
	}
	return node.decodeStoredNodeFields(dec, count)
}

func (node *Node) decodeStoredNodeFields(dec *msgpack.Decoder, count int) error {
	metadata := node.RuntimeMetadata()
	defer func() { node.SetRuntimeMetadata(metadata) }()
	for i := 0; i < count; i++ {
		key, err := dec.DecodeString()
		if err != nil {
			return err
		}
		switch key {
		case "ID":
			err = dec.Decode(&node.ID)
		case "Labels":
			err = dec.Decode(&node.Labels)
		case "Properties":
			err = dec.Decode(&node.Properties)
		case "CreatedAt":
			err = dec.Decode(&node.CreatedAt)
		case "UpdatedAt":
			err = dec.Decode(&node.UpdatedAt)
		case "NamedEmbeddings":
			err = dec.Decode(&node.NamedEmbeddings)
		case "ChunkEmbeddings":
			err = dec.Decode(&node.ChunkEmbeddings)
		case "EmbedMeta":
			var decoded map[string]any
			decoded, err = decodeStoredNodeMetadata(dec)
			if err == nil {
				node.EmbedMeta = decoded
			}
		case "EmbeddingsStoredSeparately":
			err = dec.Decode(&metadata.EmbeddingsStoredSeparately)
		case "VisibilitySuppressed":
			err = dec.Decode(&metadata.VisibilitySuppressed)
		default:
			err = dec.Skip()
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// decodeStoredNodeMetadata preserves the generic MessagePack values while
// bounding the outer map before reserving capacity for its entries.
func decodeStoredNodeMetadata(dec *msgpack.Decoder) (map[string]any, error) {
	code, err := dec.PeekCode()
	if err != nil {
		return nil, err
	}
	if code != msgpcode.Map16 && code != msgpcode.Map32 {
		return dec.DecodeMap()
	}
	count, err := dec.DecodeMapLen()
	if err != nil || count == -1 {
		return nil, err
	}
	capacity := 0
	if _, sized := dec.Buffered().(interface{ Len() int }); sized {
		if err := validateMessagePackCollection(dec, count, 2); err != nil {
			return nil, err
		}
		capacity = count
	}
	// Streams without a known byte length grow with successfully read entries.
	metadata := make(map[string]any, capacity)
	for range count {
		key, err := dec.DecodeString()
		if err != nil {
			return nil, err
		}
		var value any
		if err := dec.Decode(&value); err != nil {
			return nil, err
		}
		metadata[key] = value
	}
	return metadata, nil
}

// decodeMetadata reads into a fresh node. A scan can recognize the exact
// map emitted by EncodeMsgpack for property-free metadata with no flags.
// A body-only scan can also validate and skip inline named vectors. Compare the constant sections in place instead of allocating
// ten key strings per row. The variable fields still use their ordinary
// decoders. Any mismatch, including an older or damaged record, belongs
// to decodeValue so the scan reports the same error as a point read.
func (d *projectedNodeDecoder) decodeMetadata(data []byte, node *Node) error {
	if d == nil {
		return decodeValue(data, node)
	}
	const (
		id      = "\x8a\xa2ID"
		labels  = "\xa6Labels"
		created = "\xaaProperties\xc0\xa9CreatedAt"
		updated = "\xa9UpdatedAt"
		named   = "\xafNamedEmbeddings"
		suffix  = "\xafChunkEmbeddings\xc0\xa9EmbedMeta\xc0" +
			"\xbaEmbeddingsStoredSeparately\xc2\xb4VisibilitySuppressed\xc2"
		tail = named + "\xc0" + suffix
	)
	format, payload, ok, err := splitSerializationHeader(data)
	if err != nil || !ok || format != serializerIDMsgpack || !bytes.HasPrefix(payload, []byte(id)) {
		return decodeValue(data, node)
	}
	plain := bytes.HasSuffix(payload, []byte(tail))
	if !plain && !d.stripNamed {
		return decodeValue(data, node)
	}
	d.reader.Reset(payload[len(id):])
	defer d.reader.Reset(nil)
	if d.dec == nil {
		d.dec = msgpack.NewDecoder(&d.reader)
	}
	skip := func(key string) bool {
		if !bytes.HasPrefix(payload[len(payload)-d.reader.Len():], []byte(key)) {
			return false
		}
		_, err := d.reader.Seek(int64(len(key)), io.SeekCurrent)
		return err == nil
	}
	if d.dec.Decode(&node.ID) == nil && skip(labels) && d.dec.Decode(&node.Labels) == nil &&
		skip(created) && d.dec.Decode(&node.CreatedAt) == nil && skip(updated) &&
		d.dec.Decode(&node.UpdatedAt) == nil {
		if plain && d.reader.Len() == len(tail) {
			return nil
		}
		if d.stripNamed && skip(named) {
			if rest, ok := afterCanonicalNamedEmbeddings(payload[len(payload)-d.reader.Len():]); ok {
				if bytes.Equal(rest, []byte(suffix)) {
					return nil
				}
				// Chunk metadata and visibility flags can coexist with named
				// vectors. Decode the remaining four fields through the wire owner.
				d.reader.Reset(rest)
				if err := node.decodeStoredNodeFields(d.dec, 4); err == nil && d.reader.Len() == 0 {
					return nil
				}
			}
		}
	}
	*node = Node{}
	return decodeValue(data, node)
}

// afterCanonicalNamedEmbeddings verifies nil or a map without trusting lengths
// or allocating vectors. Other encodings go through the ordinary decoder,
// including noncanonical numbers and any malformed or truncated data.
func afterCanonicalNamedEmbeddings(data []byte) ([]byte, bool) {
	// Sidecar-only nodes may carry non-default chunk metadata after a nil
	// named map. Consume the marker without decoding the header a second time.
	if len(data) != 0 && data[0] == msgpcode.Nil {
		return data[1:], true
	}
	count, rest, err := msgp.ReadMapHeaderBytes(data)
	if err != nil {
		return nil, false
	}
	for range count {
		_, rest, err = msgp.ReadStringZC(rest)
		if err != nil {
			return nil, false
		}
		var dims uint32
		dims, rest, err = msgp.ReadArrayHeaderBytes(rest)
		if err != nil || uint64(dims) > uint64(len(rest)/msgp.Float32Size) {
			return nil, false
		}
		for range dims {
			if rest[0] != msgpcode.Float {
				return nil, false
			}
			rest = rest[msgp.Float32Size:]
		}
	}
	return rest, true
}
