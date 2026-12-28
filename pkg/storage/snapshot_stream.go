package storage

// Snapshot Edge encoder convergence author: Claude (storage-format-owners lane), 30 October 2026.

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

var ErrStreamingSnapshotUnsupported = errors.New("streaming snapshots require storage.StreamingEngine")

const (
	streamSnapshotMagic       = "NDS2"
	streamSnapshotVersion     = byte(3)
	streamSnapshotNode        = byte(1)
	streamSnapshotEdge        = byte(2)
	streamSnapshotSchema      = byte(3)
	streamSnapshotFooter      = byte(0xff)
	defaultSnapshotRecordSize = 16 << 20
)

type SnapshotOptions struct {
	Sequence       uint64
	MaxRecordBytes int64
	// EncryptionKey is the explicit optional 32-byte AES-256 key for the
	// snapshot stream. Nil or empty writes the unchanged plaintext NDS2
	// stream. A set key writes the chunked authenticated envelope owned by
	// snapshot_encryption.go; the key itself is never stored in the snapshot.
	EncryptionKey []byte
	// EncryptionSuite selects the cipher for the envelope; empty preserves AES-256-GCM.
	EncryptionSuite string
}

type SnapshotMetadata struct {
	Sequence  uint64
	Timestamp time.Time
	NodeCount uint64
	EdgeCount uint64
}

// SnapshotVisitor consumes decoded entities on the context supplied to ReadSnapshot.
// A visitor may stop the read by returning an error; recovery supplies its own
// completion context when applying acknowledged data.
type SnapshotVisitor interface {
	VisitNode(context.Context, *Node) error
	VisitEdge(context.Context, *Edge) error
}

// WriteSnapshot writes lossless NDS2 v3 entity and schema frames using streaming
// enumeration. A node is exported with the managed vectors its reads return:
// a vector kept beside the node's body (EmbeddingSidecarUpdater) is part of
// the store's state, and automatic compaction truncates the journal after this
// snapshot, so a snapshot that left the vector out would rebuild the node
// without it (or with an older inline image) and leave it unable to say it
// needs embedding.
//
// A record may be as large as the frame format carries
// (materializedSnapshotRecordSize), the limit the recovery readers read with
// (the callers of readSnapshot in wal.go and wal_recovery_stream.go). The
// snapshot automatic compaction takes is written with this default (NOR-412).
// options.MaxRecordBytes can only lower that, for a caller that wants a
// bounded export.
//
// options.EncryptionKey encrypts the stream when set: the NDS2 frames pass
// through the chunked AES-256-GCM envelope of snapshot_encryption.go directly
// to writer, so no plaintext copy is staged anywhere. A nil key writes the
// plaintext NDS2 stream unchanged.
func WriteSnapshot(ctx context.Context, engine Engine, writer io.Writer, options SnapshotOptions) error {
	_, ok := ResolveStreamingEngine(engine)
	if !ok {
		return ErrStreamingSnapshotUnsupported
	}
	if err := checkNativeSnapshotPublication(engine); err != nil {
		return err
	}
	return writeSnapshotPopulation(ctx, writer, options,
		func(ctx context.Context, visit func(*Node) error) error {
			return StreamStoredNodes(ctx, engine, StreamNodesOptions{WithEmbeddings: true}, visit)
		},
		func(ctx context.Context, write func(byte, any) error) error {
			return writeSnapshotEdges(ctx, engine, write)
		},
		func(ctx context.Context, visit func(SnapshotSchema) error) error {
			return streamSnapshotSchemas(ctx, engine, visit)
		})
}

// writeSnapshotPopulation encodes one selected population through the existing
// frame owner. Acquisition determines whether that population is pinned.
func writeSnapshotPopulation(ctx context.Context, writer io.Writer, options SnapshotOptions,
	nodes func(context.Context, func(*Node) error) error,
	edges func(context.Context, func(byte, any) error) error,
	schemas func(context.Context, func(SnapshotSchema) error) error) error {
	maxRecordBytes := options.MaxRecordBytes
	if maxRecordBytes == 0 {
		maxRecordBytes = materializedSnapshotRecordSize
	}
	if maxRecordBytes < 0 || maxRecordBytes > materializedSnapshotRecordSize {
		return fmt.Errorf("snapshot max record bytes must be between 0 and %d", materializedSnapshotRecordSize)
	}

	output := writer
	var envelope *snapshotEnvelopeWriter
	if options.EncryptionSuite != "" && len(options.EncryptionKey) == 0 {
		return ErrSnapshotEncryptionRequired
	}
	if len(options.EncryptionKey) > 0 {
		var err error
		switch options.EncryptionSuite {
		case "", "aes-256-gcm":
			envelope, err = newSnapshotEnvelopeWriter(writer, options.EncryptionKey)
		case "xchacha20-poly1305":
			envelope, err = newSnapshotEnvelopeWriterForSuite(writer, options.EncryptionKey, snapshotEnvelopeSuiteXChaCha20Poly1305)
		default:
			return fmt.Errorf("unknown recovery snapshot encryption suite %q", options.EncryptionSuite)
		}
		if err != nil {
			return err
		}
		output = envelope
	}

	// A snapshot holds what storage holds: the entities the visibility
	// layer hides from reads are stored data too, and the WAL is truncated
	// once the snapshot is written.
	err := writeSnapshotRecords(output, options.Sequence, time.Now(), maxRecordBytes, nil,
		func(write func(byte, any) error) error {
			if err := nodes(ctx, func(node *Node) error {
				return write(streamSnapshotNode, snapshotNodeVectorMetadata(node))
			}); err != nil {
				return fmt.Errorf("stream snapshot nodes: %w", err)
			}
			if err := edges(ctx, write); err != nil {
				return fmt.Errorf("stream snapshot edges: %w", err)
			}
			if err := schemas(ctx, func(schema SnapshotSchema) error {
				return write(streamSnapshotSchema, schema)
			}); err != nil {
				return fmt.Errorf("stream snapshot schemas: %w", err)
			}
			return nil
		})
	if err != nil {
		return err
	}
	if envelope != nil {
		return envelope.Finish()
	}
	return nil
}

// SaveStreamingSnapshot writes a framed snapshot using temp-file, sync, and
// atomic-rename durability semantics. options.EncryptionKey encrypts the
// temporary file while it is written; the plaintext stream never reaches it.
func SaveStreamingSnapshot(ctx context.Context, engine Engine, path string, options SnapshotOptions) error {
	return saveSnapshotFile(path, func(writer io.Writer) error {
		return WriteSnapshot(ctx, engine, writer, options)
	})
}

// saveSnapshotFile owns the durable temporary-file publication for either
// live or pinned entity enumeration; both use the same encoding and cleanup.
func saveSnapshotFile(path string, write func(io.Writer) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("wal: failed to create snapshot directory: %w", err)
	}
	tmpPath := path + ".tmp"
	file, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("wal: failed to create snapshot file: %w", err)
	}
	removeTemp := true
	defer func() {
		_ = file.Close()
		if removeTemp {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := write(file); err != nil {
		return fmt.Errorf("wal: failed to encode snapshot: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("wal: failed to sync snapshot: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("wal: failed to close snapshot: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("wal: failed to rename snapshot: %w", err)
	}
	removeTemp = false
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("wal: failed to sync snapshot directory: %w", err)
	}
	return nil
}

func IsStreamingSnapshot(path string) (bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	header := make([]byte, len(streamSnapshotMagic))
	if _, err := io.ReadFull(file, header); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, err
	}
	return string(header) == streamSnapshotMagic, nil
}

// ReadSnapshot visits entities and optional schema from NDS2 v1 JSON, v2 typed
// entity frames, or v3 typed entity and schema frames.
// Unsupported versions fail before visiting entities. The non-nil ctx is
// passed unchanged to every visitor callback. It reads records up to the
// limit WriteSnapshot writes with (materializedSnapshotRecordSize); a record
// longer than 16 MiB is read progressively (readSnapshotFrameWithLimit).
func ReadSnapshot(ctx context.Context, reader io.Reader, visitor SnapshotVisitor) (SnapshotMetadata, error) {
	return readSnapshot(ctx, reader, visitor, nil, materializedSnapshotRecordSize)
}

func readSnapshot(ctx context.Context, reader io.Reader, visitor SnapshotVisitor, collection *Snapshot, maxRecordBytes int64) (SnapshotMetadata, error) {
	buffered := bufio.NewReader(reader)
	metadata, err := readSnapshotHeader(buffered)
	if err != nil {
		return metadata, err
	}

	for {
		frameType, payload, err := readSnapshotFrameWithLimit(buffered, maxRecordBytes)
		if err != nil {
			return metadata, err
		}
		switch frameType {
		case streamSnapshotNode:
			var node Node
			if err := decodeRecoveryPayload(payload, &node); err != nil {
				return metadata, err
			}
			if err := visitor.VisitNode(ctx, &node); err != nil {
				return metadata, err
			}
			metadata.NodeCount++
		case streamSnapshotEdge:
			var edge Edge
			if err := decodeRecoveryPayload(payload, &edge); err != nil {
				return metadata, err
			}
			if err := visitor.VisitEdge(ctx, &edge); err != nil {
				return metadata, err
			}
			metadata.EdgeCount++
		case streamSnapshotSchema:
			var schema SnapshotSchema
			if err := decodeRecoveryPayload(payload, &schema); err != nil {
				return metadata, err
			}
			if schema.Namespace == "" {
				return metadata, fmt.Errorf("snapshot schema has no namespace")
			}
			var definition SchemaDefinition
			if err := DecodeSchemaDefinition(schema.Definition, &definition); err != nil {
				return metadata, err
			}
			if consumer, ok := visitor.(SnapshotSchemaVisitor); ok {
				if err := consumer.VisitSchema(ctx, schema); err != nil {
					return metadata, err
				}
			}
		case streamSnapshotFooter:
			footer, err := decodeSnapshotFooter(payload)
			if err != nil {
				return metadata, err
			}
			if footer.Collection != nil {
				metadata.Timestamp = footer.Collection.Timestamp
				if collection != nil {
					collection.Version = footer.Collection.Version
				}
			}
			if footer.Nodes != metadata.NodeCount || footer.Edges != metadata.EdgeCount {
				return metadata, fmt.Errorf("streaming snapshot footer count mismatch")
			}
			if footer.Sequence != nil && *footer.Sequence != metadata.Sequence {
				return metadata, fmt.Errorf("streaming snapshot header has sequence %d, its footer %d", metadata.Sequence, *footer.Sequence)
			}
			if _, err := buffered.Peek(1); err != io.EOF {
				if err != nil {
					return metadata, err
				}
				return metadata, fmt.Errorf("trailing data after streaming snapshot footer")
			}
			return metadata, nil
		default:
			return metadata, fmt.Errorf("unknown streaming snapshot frame type %d", frameType)
		}
	}
}

// decodeSnapshotFooter reads typed snapshot completion metadata. It is kept
// separate from readSnapshot so schema frames remain exclusively decoded by
// the version-aware schema codec.
func decodeSnapshotFooter(payload []byte) (snapshotCompletion, error) {
	var footer snapshotCompletion
	err := json.Unmarshal(payload, &footer)
	return footer, err
}

func readSnapshotHeader(buffered *bufio.Reader) (SnapshotMetadata, error) {
	var metadata SnapshotMetadata
	magic := make([]byte, len(streamSnapshotMagic))
	if _, err := io.ReadFull(buffered, magic); err != nil || string(magic) != streamSnapshotMagic {
		return metadata, fmt.Errorf("invalid streaming snapshot header")
	}
	version, err := buffered.ReadByte()
	if err != nil || (version != 1 && version != 2 && version != streamSnapshotVersion) {
		return metadata, fmt.Errorf("unsupported streaming snapshot version")
	}
	var timestamp int64
	if err := binary.Read(buffered, binary.LittleEndian, &metadata.Sequence); err != nil {
		return metadata, err
	}
	if err := binary.Read(buffered, binary.LittleEndian, &timestamp); err != nil {
		return metadata, err
	}
	metadata.Timestamp = time.Unix(0, timestamp)
	return metadata, nil
}

// A snapshot has one writer and one reusable encoder for all of its frames.
// Neither output bytes nor scratch escape to the next stream or goroutine.
type snapshotFrameWriter struct {
	writer  io.Writer
	encoder valueEncoder
	scratch [5]byte
}

func (w *snapshotFrameWriter) write(frameType byte, value any, maxRecordBytes int64) error {
	var payload []byte
	var err error
	var edge *Edge
	var properties snapshotPropertyWriter
	if frameType == streamSnapshotEdge {
		switch typed := value.(type) {
		case *snapshotEdgeTranscoder:
			edge, properties = &typed.edge, typed
		case *Edge:
			edge = typed
		case Edge:
			edge = &typed
		}
		if edge != nil && properties == nil {
			edge = prepareRecoveryEdge(edge)
			properties = snapshotDecodedProperties(edge.Properties)
		}
	}
	if edge != nil {
		// Stored-body and decoded edges share one record encoder. Only snapshot
		// edge maps sort their keys; the format is unchanged.
		w.encoder.reset(storedValueFraming)
		w.encoder.msgpack.SetSortMapKeys(true)
		err = encodeSnapshotEdge(w.encoder.msgpack, edge, properties)
		payload = w.encoder.buffer.Bytes()
	} else {
		payload, err = w.encoder.recovery(value)
	}
	if err != nil {
		return err
	}
	if int64(len(payload)) > maxRecordBytes {
		return fmt.Errorf("snapshot record is %d bytes, exceeds limit %d", len(payload), maxRecordBytes)
	}
	w.scratch[0] = frameType
	binary.LittleEndian.PutUint32(w.scratch[1:], uint32(len(payload)))
	if _, err := w.writer.Write(w.scratch[:]); err != nil {
		return err
	}
	if _, err := w.writer.Write(payload); err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(w.scratch[:4], crc32Checksum(payload))
	_, err = w.writer.Write(w.scratch[:4])
	return err
}

func readSnapshotFrame(reader io.Reader) (byte, []byte, error) {
	return readSnapshotFrameWithLimit(reader, defaultSnapshotRecordSize)
}

func readSnapshotFrameWithLimit(reader io.Reader, maxRecordBytes int64) (byte, []byte, error) {
	var frameType [1]byte
	if _, err := io.ReadFull(reader, frameType[:]); err != nil {
		return 0, nil, fmt.Errorf("streaming snapshot missing completion footer: %w", err)
	}
	var length uint32
	if err := binary.Read(reader, binary.LittleEndian, &length); err != nil {
		return 0, nil, err
	}
	if int64(length) > maxRecordBytes {
		return 0, nil, fmt.Errorf("streaming snapshot record exceeds reader limit")
	}
	var payload []byte
	if length <= defaultSnapshotRecordSize {
		payload = make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return 0, nil, err
		}
	} else {
		// Materialized backups historically had no streaming-record bound. Read
		// progressively so a forged large length does not preallocate gigabytes.
		var err error
		payload, err = io.ReadAll(io.LimitReader(reader, int64(length)))
		if err != nil {
			return 0, nil, err
		}
		if int64(len(payload)) != int64(length) {
			return 0, nil, io.ErrUnexpectedEOF
		}
	}
	var expectedCRC uint32
	if err := binary.Read(reader, binary.LittleEndian, &expectedCRC); err != nil {
		return 0, nil, err
	}
	if crc32Checksum(payload) != expectedCRC {
		return 0, nil, fmt.Errorf("streaming snapshot checksum mismatch")
	}
	return frameType[0], payload, nil
}
