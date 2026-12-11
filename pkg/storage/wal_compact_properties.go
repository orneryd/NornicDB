package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/tinylib/msgp/msgp"
)

// WAL-local property copies replace exact encoded values of an earlier image
// of the same entity. The surrounding record, including keys, property order,
// operation order and custom encoder output, remains byte-for-byte portable
// after expansion. The reserved MessagePack code makes an unsupported reader
// reject the wrapper rather than decoding a partial image.
var walPropertyMagic = [...]byte{0xc1, 'N', 'P', 1}

// Extra room for framing a compact entity payload (without a schema).
const walCompactEnvelopeAllowance = 512

const walPropertyHeaderSize = 12
const walPropertyRefSize = 12
const walPropertyMinValue = 1024
const walPropertyMinTransaction = 64 << 10
const walPropertyMaxTransaction = maxBufferedWALPayloadBytes

type walPropertyRange struct{ start, size int }
type walPropertyRef struct{ start, source, size int }
type walPropertyEntity struct {
	node bool
	id   string
}

// walkEncodedMap walks a trusted, just-encoded map. The visitor consumes its
// value from valueAndRest. No caller-provided MessagePack encoders run again.
func walkEncodedMap(data []byte, visit func(key []byte, valueAndRest []byte) ([]byte, error)) ([]byte, error) {
	count, data, err := msgp.ReadMapHeaderBytes(data)
	if err != nil {
		return nil, err
	}
	for range count {
		key, rest, err := msgp.ReadStringZC(data)
		if err != nil {
			return nil, err
		}
		data, err = visit(key, rest)
		if err != nil {
			return nil, err
		}
	}
	return data, nil
}

type walPropertyPlanner struct {
	data    []byte
	ops     []Operation
	prior   map[walPropertyEntity]map[string]walPropertyRange
	refs    []walPropertyRef
	savings int
}

func (p *walPropertyPlanner) changes(data []byte) ([]byte, error) {
	count, rest, err := msgp.ReadArrayHeaderBytes(data)
	if err != nil || uint64(count) != uint64(len(p.ops)) {
		return nil, ErrInvalidData
	}
	for _, op := range p.ops {
		var key walPropertyEntity
		var field string
		var update bool
		switch op.Type {
		case OpCreateNode, OpUpdateNode:
			if op.Node == nil {
				return nil, ErrInvalidData
			}
			key = walPropertyEntity{true, string(op.Node.ID)}
			field = "Node"
			update = op.Type == OpUpdateNode
		case OpCreateEdge, OpUpdateEdge:
			if op.Edge == nil {
				return nil, ErrInvalidData
			}
			key = walPropertyEntity{false, string(op.Edge.ID)}
			field = "Edge"
			update = op.Type == OpUpdateEdge
		case OpDeleteNode:
			delete(p.prior, walPropertyEntity{true, string(op.NodeID)})
		case OpDeleteEdge:
			delete(p.prior, walPropertyEntity{false, string(op.EdgeID)})
		default:
			return nil, ErrInvalidData
		}
		var last map[string]walPropertyRange
		if field != "" {
			if update {
				last = p.prior[key]
			}
			delete(p.prior, key)
		}
		rest, err = walkEncodedMap(rest, func(k, val []byte) ([]byte, error) {
			if field == "" || string(k) != field {
				return msgp.Skip(val)
			}
			return walkEncodedMap(val, func(k, val []byte) ([]byte, error) {
				if string(k) != "Properties" {
					return msgp.Skip(val)
				}
				var next map[string]walPropertyRange
				rest, err := walkEncodedMap(val, func(property, value []byte) ([]byte, error) {
					tail, err := msgp.Skip(value)
					if err != nil {
						return nil, err
					}
					size := len(value) - len(tail)
					if size < walPropertyMinValue {
						return tail, nil
					}
					start := len(p.data) - len(value)
					r := walPropertyRange{start, size}
					if prev, found := last[string(property)]; found && prev.size == size && bytes.Equal(p.data[prev.start:prev.start+size], value[:size]) {
						p.refs = append(p.refs, walPropertyRef{start, prev.start, size})
						p.savings += size
					}
					if next == nil {
						next = make(map[string]walPropertyRange)
					}
					next[string(property)] = r
					return tail, nil
				})
				if len(next) != 0 {
					p.prior[key] = next
				}
				return rest, err
			})
		})
		if err != nil {
			return nil, err
		}
	}
	return rest, nil
}

func compactWALPropertyPayload(data []byte, ops []Operation) []byte {
	return compactWALProperties(data, ops, false)
}
func compactWALProperties(data []byte, ops []Operation, owned bool) []byte {
	if len(ops) < 2 || len(data) < walPropertyMinTransaction || len(data) > walPropertyMaxTransaction {
		return data
	}
	p := walPropertyPlanner{data: data, ops: ops, prior: make(map[walPropertyEntity]map[string]walPropertyRange)}
	tail, err := walkEncodedMap(data, func(key, val []byte) ([]byte, error) {
		if string(key) == "Changes" {
			return p.changes(val)
		}
		return msgp.Skip(val)
	})
	header := walPropertyHeaderSize + len(p.refs)*walPropertyRefSize
	if err != nil || len(tail) != 0 || p.savings <= header {
		return data
	}
	size := header + len(data) - p.savings
	// Move literals toward the front before making room for the reference table.
	var out []byte
	// A third of the allocation is reserved for each of the envelope writer,
	// private replay bytes, and the compact record exposed to the codec.
	// Keep the existing layout for records fitting in one third of the input.
	// When relying on spare capacity, leave room for the envelope as well:
	// a buffer that fits only its payload grows on the framing bytes.
	useTail := owned && size <= max(len(data), cap(data)-walCompactEnvelopeAllowance)/3
	if useTail {
		out = data[:0]
	} else {
		out = make([]byte, header, size)
	}
	pos := 0
	for _, ref := range p.refs {
		out = append(out, data[pos:ref.start]...)
		pos = ref.start + ref.size
	}
	out = append(out, data[pos:]...)
	if useTail {
		tail := data[cap(data)-size : cap(data) : cap(data)]
		copy(tail[header:], out)
		out = tail
	}
	copy(out, walPropertyMagic[:])
	binary.LittleEndian.PutUint32(out[4:], uint32(len(data)))
	binary.LittleEndian.PutUint32(out[8:], uint32(len(p.refs)))
	for i, r := range p.refs {
		meta := out[walPropertyHeaderSize+i*walPropertyRefSize:]
		binary.LittleEndian.PutUint32(meta, uint32(r.start))
		binary.LittleEndian.PutUint32(meta[4:], uint32(r.source))
		binary.LittleEndian.PutUint32(meta[8:], uint32(r.size))
	}
	return out
}

// expandWALPropertyPayload bounds the complete output and validates all copy
// instructions (including the amount of literal data) before allocating it.
func expandWALPropertyPayload(data []byte) ([]byte, error) {
	if len(data) == 0 || data[0] != walPropertyMagic[0] {
		return data, nil
	}
	if len(data) < walPropertyHeaderSize || !bytes.Equal(data[:4], walPropertyMagic[:]) {
		return nil, ErrInvalidData
	}
	size := uint64(binary.LittleEndian.Uint32(data[4:]))
	count := uint64(binary.LittleEndian.Uint32(data[8:]))
	header := walPropertyHeaderSize + count*walPropertyRefSize
	if size > walPropertyMaxTransaction || size <= uint64(len(data)) || count == 0 || count > size/walPropertyMinValue || header > uint64(len(data)) {
		return nil, ErrInvalidData
	}
	readRef := func(i uint64) (uint64, uint64, uint64) {
		part := data[walPropertyHeaderSize+i*walPropertyRefSize:]
		return uint64(binary.LittleEndian.Uint32(part)), uint64(binary.LittleEndian.Uint32(part[4:])), uint64(binary.LittleEndian.Uint32(part[8:]))
	}
	var end, copied uint64
	for i := range count {
		at, source, n := readRef(i)
		if n < walPropertyMinValue || at < end || at+n > size || source+n > at {
			return nil, ErrInvalidData
		}
		end = at + n
		copied += n
	}
	if size-copied != uint64(len(data))-header {
		return nil, ErrInvalidData
	}
	out := make([]byte, size)
	end = 0
	literal := header
	for i := range count {
		at, source, n := readRef(i)
		gap := at - end
		copy(out[end:at], data[literal:literal+gap])
		literal += gap
		copy(out[at:at+n], out[source:source+n])
		end = at + n
	}
	copy(out[end:], data[literal:])
	return out, nil
}

func decodeWALEntityPayload(data []byte) (EntityTransactionEnvelope, []Operation, error) {
	full, err := expandWALPropertyPayload(data)
	if err != nil {
		return EntityTransactionEnvelope{}, nil, fmt.Errorf("compact WAL property record: %w", err)
	}
	return DecodeEntityTransaction(full)
}

// compactProperties keeps the expanded transaction's existing frame-policy
// and store-value admission. A record near an uncertain header boundary stays
// canonical. Schema-bearing mixed records retain their existing encoding.
func (w *WAL) compactProperties(record *walEntityCommitData, ops []Operation, namespace string) {
	w.compactRecordProperties(record, ops, namespace, false)
}
func (w *WAL) compactRecordProperties(record *walEntityCommitData, ops []Operation, namespace string, owned bool) {
	if !w.compactEntityProperties || record.Schema != nil {
		return
	}
	original := record.Payload
	large := uint64(len(original)) > uint64(walMaxEntrySize)
	if large && w.recordPolicy != WALRecordsLarge {
		return
	}
	if !large && uint64(len(original))+uint64(maxAppendHeaderSize)+6*uint64(len(namespace))+512 >= uint64(walMaxEntrySize) {
		return
	}
	encoded := compactWALProperties(original, ops, owned)
	if len(encoded) < len(original) {
		record.Payload = encoded
		record.expandedLarge = large
	}
}
