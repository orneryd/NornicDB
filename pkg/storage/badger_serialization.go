// Package storage - Serialization helpers for BadgerDB.
//
// All new writes use msgpack with a small header. Legacy gob bodies (no
// header) are still decodable for one purpose only: the offline in-place
// migration tool that rewrites them as msgpack. The encoder NEVER emits
// gob.
package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/util"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	serializationMagic   = "\xffNDB"
	serializationVersion = byte(1)
	serializerIDGob      = byte(1) // legacy: still decoded; never emitted
	serializerIDMsgpack  = byte(2)
)

// init registers types with gob for the legacy decoder. New writes never
// touch gob, but historical bodies in pre-msgpack data directories still
// decode through this path until the migration tool rewrites them.
func init() {
	msgpack.RegisterExtEncoder(40, storedTime{}, encodeStoredTime)
	msgpack.RegisterExtDecoder(40, storedTime{}, decodeStoredTime)
	gob.Register(int(0))
	gob.Register(int32(0))
	gob.Register(int64(0))
	gob.Register(float32(0))
	gob.Register(float64(0))
	gob.Register("")
	gob.Register(true)
	gob.Register(time.Time{})

	gob.Register([]interface{}{})
	gob.Register([]string{})
	gob.Register([]int{})
	gob.Register([]int32{})
	gob.Register([]int64{})
	gob.Register([]float32{})
	gob.Register([]float64{})
	gob.Register([]bool{})

	gob.Register(map[string]interface{}{})
}

type storedTime struct{ value time.Time }

func encodeStoredTime(_ *msgpack.Encoder, value reflect.Value) ([]byte, error) {
	timestamp := value.Interface().(storedTime).value
	zoneID := timestamp.Location().String()
	if !strings.Contains(zoneID, "/") {
		zoneID = ""
	}
	data := make([]byte, 16+len(zoneID))
	binary.BigEndian.PutUint64(data[0:8], uint64(timestamp.Unix()))
	binary.BigEndian.PutUint32(data[8:12], uint32(timestamp.Nanosecond()))
	_, offset := timestamp.Zone()
	binary.BigEndian.PutUint32(data[12:16], uint32(int32(offset)))
	copy(data[16:], zoneID)
	return data, nil
}

func decodeStoredTime(decoder *msgpack.Decoder, value reflect.Value, length int) error {
	if length < 16 {
		return fmt.Errorf("invalid stored time payload length %d", length)
	}
	data := make([]byte, length)
	if err := decoder.ReadFull(data); err != nil {
		return err
	}
	seconds := int64(binary.BigEndian.Uint64(data[0:8]))
	nanos := int64(binary.BigEndian.Uint32(data[8:12]))
	offset := int(int32(binary.BigEndian.Uint32(data[12:16])))
	location := time.FixedZone("", offset)
	if zoneID := string(data[16:]); zoneID != "" {
		loaded, err := time.LoadLocation(zoneID)
		if err != nil {
			return err
		}
		location = loaded
	}
	value.Set(reflect.ValueOf(storedTime{value: time.Unix(seconds, nanos).In(location)}))
	return nil
}

// encodeValue serializes value as msgpack with the standard header. There
// is no longer a runtime serializer choice — msgpack is the only format
// the engine emits.
func encodeValue(value any) ([]byte, error) {
	encoder := getValueEncoder()
	defer putValueEncoder(encoder)
	payload, err := encoder.encode(value, storedValueFraming)
	if err != nil {
		return nil, err
	}
	return encoder.ownedBytes(payload), nil
}

// valueEncoder owns its output until the next encode. Streams retain one;
// callers that need owned bytes use ownedBytes before releasing the encoder.
type valueEncoder struct {
	buffer        bytes.Buffer
	msgpack       *msgpack.Encoder
	semantic      semanticTransactionScratch
	walCompressed []byte
}

var valueEncoders = sync.Pool{New: func() any { return new(valueEncoder) }}

func getValueEncoder() *valueEncoder { return valueEncoders.Get().(*valueEncoder) }

func putValueEncoder(encoder *valueEncoder) {
	encoder.semantic.release()
	if cap(encoder.walCompressed) > maxWALCompressionScratchBytes {
		encoder.walCompressed = nil
	}
	// Do not retain unusually large materialized records between requests.
	if encoder.buffer.Cap() > defaultSnapshotRecordSize {
		return
	}
	valueEncoders.Put(encoder)
}

// ownedBytes transfers a large output that the pool will discard, when doing
// so does not retain much unused buffer capacity. Pooled outputs stay detached.
func (e *valueEncoder) ownedBytes(payload []byte) []byte {
	if e.buffer.Cap() > defaultSnapshotRecordSize && e.buffer.Cap()-len(payload) <= len(payload)/4 {
		return payload[:len(payload):len(payload)]
	}
	return bytes.Clone(payload)
}

type valueFraming bool

const (
	storedValueFraming    valueFraming = true
	rawMessagePackFraming valueFraming = false
)

func (e *valueEncoder) encode(value any, framing valueFraming) ([]byte, error) {
	return e.encodeTo(&e.buffer, value, framing)
}

// encodeTo writes directly to the destination. A pooled encoder must release
// external destinations before the caller can reuse or release them.
func (e *valueEncoder) encodeTo(dst *bytes.Buffer, value any, framing valueFraming) ([]byte, error) {
	e.resetTo(dst, framing)
	err := e.msgpack.Encode(value)
	if dst != &e.buffer {
		e.msgpack.Reset(&e.buffer)
	}
	if err != nil {
		return nil, err
	}
	return dst.Bytes(), nil
}

func (e *valueEncoder) reset(framing valueFraming) {
	e.resetTo(&e.buffer, framing)
}

func (e *valueEncoder) resetTo(dst *bytes.Buffer, framing valueFraming) {
	dst.Reset()
	if framing == storedValueFraming {
		dst.WriteString(serializationMagic)
		dst.WriteByte(serializationVersion)
		dst.WriteByte(serializerIDMsgpack)
	}
	if e.msgpack == nil {
		e.msgpack = msgpack.NewEncoder(dst)
	} else {
		// Reset options and dictionaries just as msgpack.Marshal does.
		e.msgpack.Reset(dst)
	}
}

// decodeValue reads a value emitted by encodeValue OR a legacy
// header-less gob body. Legacy gob handling exists solely so the
// in-place migration tool can read old data; the engine's hot path will
// only ever see msgpack bodies in databases written by current code.
func decodeValue(data []byte, value any) error {
	headerSerializer, payload, ok, err := splitSerializationHeader(data)
	if err != nil {
		return err
	}
	if ok {
		switch headerSerializer {
		case serializerIDMsgpack:
			return util.DecodeMsgpackBytes(payload, value)
		case serializerIDGob:
			return decodeStoredGob(payload, value)
		default:
			return fmt.Errorf("unsupported storage serializer id: %d", headerSerializer)
		}
	}
	// Legacy fallback: pre-header gob bodies.
	return decodeStoredGob(data, value)
}

// splitSerializationHeader returns the serializer id from the leading
// header bytes, or ok=false if data has no recognizable header.
func splitSerializationHeader(data []byte) (byte, []byte, bool, error) {
	if len(data) < len(serializationMagic)+2 {
		return 0, nil, false, nil
	}
	if string(data[:len(serializationMagic)]) != serializationMagic {
		return 0, nil, false, nil
	}
	version := data[len(serializationMagic)]
	if version != serializationVersion {
		return 0, nil, false, fmt.Errorf("unsupported serialization version: %d", version)
	}
	return data[len(serializationMagic)+1], data[len(serializationMagic)+2:], true, nil
}

// serializeNode converts a Node to bytes for BadgerDB storage.
func serializeNode(node *Node) ([]byte, error) {
	data, err := encodeValue(node)
	if err != nil {
		return nil, fmt.Errorf("encoding node: %w", err)
	}
	return data, nil
}

// deserializeNode converts stored bytes back to a Node.
func deserializeNode(data []byte) (*Node, error) {
	var node Node
	if err := decodeValue(data, &node); err != nil {
		return nil, fmt.Errorf("decoding node: %w", err)
	}
	return &node, nil
}

// serializeEdge converts an Edge to bytes for BadgerDB storage.
func serializeEdge(edge *Edge) ([]byte, error) {
	data, err := encodeValue(edge)
	if err != nil {
		return nil, fmt.Errorf("encoding edge: %w", err)
	}
	return data, nil
}

// deserializeEdge converts stored bytes back to an Edge.
func deserializeEdge(data []byte) (*Edge, error) {
	var edge Edge
	if err := decodeValue(data, &edge); err != nil {
		return nil, fmt.Errorf("decoding edge: %w", err)
	}
	return &edge, nil
}
