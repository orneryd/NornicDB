package storage

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
)

// ReplicationCheckpoint identifies the exact native graph-and-schema snapshot
// bytes and the local journal sequence they contain. The replication protocol
// binds these values to the authenticated source and its history. The digest
// alone conveys no promotion authority.
type ReplicationCheckpoint struct {
	Sequence uint64
	SHA256   [sha256.Size]byte
}

// WriteReplicationCheckpoint exports one pinned graph-and-schema cut of this
// WAL-backed native store. It waits for accepted writes and write-behind
// application before pinning the store, then streams outside mutation
// admission. It leaves the journal and ordinary recovery snapshots intact.
// The caller owns the destination and authenticates the checkpoint manifest
// and any later journal entries to the receiver. The sequence in options is
// assigned by the writer.
func (w *WALEngine) WriteReplicationCheckpoint(ctx context.Context, dst io.Writer, options SnapshotOptions) (ReplicationCheckpoint, error) {
	return w.WriteReplicationCheckpointAtPin(ctx, dst, options, nil)
}

// WriteReplicationCheckpointAtPin calls pinned once the native cut and read
// view are fixed, before writing any bytes. A caller coordinating a second
// journal can verify its paired cut at that point.
func (w *WALEngine) WriteReplicationCheckpointAtPin(ctx context.Context, dst io.Writer, options SnapshotOptions, pinned func() error) (ReplicationCheckpoint, error) {
	if dst == nil {
		return ReplicationCheckpoint{}, ErrInvalidData
	}
	if w.wal == nil || !w.work.Enter() {
		return ReplicationCheckpoint{}, ErrWALClosed
	}
	defer w.work.Leave()

	source, cut, err := w.pinReplicationCheckpoint(ctx)
	if err != nil {
		return ReplicationCheckpoint{}, err
	}
	defer source.view.Close()
	if pinned != nil {
		if err := pinned(); err != nil {
			return ReplicationCheckpoint{}, err
		}
	}

	digest := sha256.New()
	options.Sequence = cut
	if err := writeSnapshotPopulation(ctx, io.MultiWriter(dst, digest), options,
		source.StreamNodes, source.StreamEdges, source.StreamSchemas); err != nil {
		return ReplicationCheckpoint{}, err
	}
	var checkpoint ReplicationCheckpoint
	checkpoint.Sequence = cut
	digest.Sum(checkpoint.SHA256[:0])
	return checkpoint, nil
}

func (w *WALEngine) pinReplicationCheckpoint(ctx context.Context) (*storedSnapshotSource, uint64, error) {
	if err := w.admitSnapshotCut(ctx); err != nil {
		return nil, 0, err
	}
	defer w.mutationMu.Unlock()
	if err := checkNativeSnapshotPublication(w.engine); err != nil {
		return nil, 0, err
	}
	native, ok := UnwrapEngine(w.engine).(*BadgerEngine)
	if !ok || native.IsInMemory() {
		return nil, 0, fmt.Errorf("replication checkpoint requires a persistent native store")
	}
	if err := native.FlushWriteBehind(ctx); err != nil {
		return nil, 0, err
	}
	cut, err := w.wal.NativeRestoreBoundary()
	if err != nil {
		return nil, 0, err
	}
	source, err := openStoredSnapshotSource(ctx, w.engine)
	if err != nil {
		return nil, 0, err
	}
	if source.target.scope != "" {
		source.view.Close()
		return nil, 0, fmt.Errorf("replication checkpoint requires the whole native store")
	}
	return source, cut, nil
}

type checkpointValidationVisitor struct{}

func (checkpointValidationVisitor) VisitNode(ctx context.Context, _ *Node) error {
	return ctx.Err()
}

func (checkpointValidationVisitor) VisitEdge(ctx context.Context, _ *Edge) error {
	return ctx.Err()
}

func (checkpointValidationVisitor) VisitSchema(ctx context.Context, _ SnapshotSchema) error {
	return ctx.Err()
}

func openReplicationCheckpoint(src io.Reader, key []byte) (*bufio.Reader, error) {
	decoded, err := openSnapshotStream(src, key)
	if err != nil {
		return nil, err
	}
	buffered := bufio.NewReader(decoded)
	header, err := buffered.Peek(len(streamSnapshotMagic) + 1)
	if err != nil {
		return nil, err
	}
	if string(header[:len(streamSnapshotMagic)]) != streamSnapshotMagic || header[len(streamSnapshotMagic)] != streamSnapshotVersion {
		return nil, fmt.Errorf("replication checkpoint requires the graph-and-schema snapshot format")
	}
	return buffered, nil
}

func readReplicationCheckpoint(ctx context.Context, src io.Reader, key []byte, expected ReplicationCheckpoint, visitor SnapshotVisitor) (SnapshotMetadata, error) {
	digest := sha256.New()
	buffered, err := openReplicationCheckpoint(io.TeeReader(src, digest), key)
	if err != nil {
		return SnapshotMetadata{}, err
	}
	metadata, err := readSnapshot(ctx, buffered, visitor, nil, materializedSnapshotRecordSize)
	if err != nil {
		return SnapshotMetadata{}, err
	}
	var actual [sha256.Size]byte
	digest.Sum(actual[:0])
	if metadata.Sequence != expected.Sequence || actual != expected.SHA256 {
		return SnapshotMetadata{}, fmt.Errorf("replication checkpoint does not match the source sequence or digest")
	}
	return metadata, nil
}

// InstallReplicationCheckpoint restores a verified cut into a fresh, private
// native store that the caller exclusively owns. The authenticated manifest
// must describe the immutable seekable stream supplied by the source. This
// checks the entire stream before applying it and rechecks during restore.
// On failure, keep the destination unpublished and discard it. The caller
// must reconcile later journal records before using the store as a replica.
func InstallReplicationCheckpoint(ctx context.Context, destination *BadgerEngine, src io.ReadSeeker, key []byte, expected ReplicationCheckpoint) (SnapshotMetadata, error) {
	if destination == nil || destination.IsInMemory() || src == nil {
		return SnapshotMetadata{}, ErrInvalidData
	}
	origin, err := src.Seek(0, io.SeekCurrent)
	if err != nil {
		return SnapshotMetadata{}, err
	}
	if _, err := readReplicationCheckpoint(ctx, src, key, expected, checkpointValidationVisitor{}); err != nil {
		return SnapshotMetadata{}, err
	}
	if _, err := src.Seek(origin, io.SeekStart); err != nil {
		return SnapshotMetadata{}, err
	}
	if err := requireEmptyReplicationDestination(ctx, destination); err != nil {
		return SnapshotMetadata{}, err
	}
	if err := beginRecoveryPropertyRestore(destination); err != nil {
		return SnapshotMetadata{}, err
	}
	visitor := newRecoverySnapshotVisitor(destination, recoveryBatchSize)
	metadata, err := readReplicationCheckpoint(ctx, src, key, expected, visitor)
	if err != nil {
		return SnapshotMetadata{}, err
	}
	if err := visitor.Flush(ctx); err != nil {
		return SnapshotMetadata{}, err
	}
	if err := destination.FlushWriteBehind(ctx); err != nil {
		return SnapshotMetadata{}, err
	}
	if err := destination.recordRebuiltEntityHistoryFloors(ctx); err != nil {
		return SnapshotMetadata{}, err
	}
	if err := destination.Sync(); err != nil {
		return SnapshotMetadata{}, err
	}
	return metadata, nil
}

func requireEmptyReplicationDestination(ctx context.Context, db *BadgerEngine) error {
	source, err := openStoredSnapshotSource(ctx, db)
	if err != nil {
		return err
	}
	defer source.view.Close()
	notEmpty := fmt.Errorf("replication checkpoint requires an empty graph and schema destination")
	if err := source.StreamNodes(ctx, func(*Node) error { return notEmpty }); err != nil {
		return err
	}
	if err := source.StreamEdges(ctx, func(byte, any) error { return notEmpty }); err != nil {
		return err
	}
	return source.StreamSchemas(ctx, func(SnapshotSchema) error { return notEmpty })
}
