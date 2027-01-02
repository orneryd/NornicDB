package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
)

// ReplicationSource identifies the authenticated pair and the primary's
// current history. The transport must establish these values before passing a
// source to staging. Reusing a node name does not establish the same epoch.
type ReplicationSource struct {
	Primary string
	Standby string
	Epoch   string
}

func (s ReplicationSource) valid() bool {
	return s.Primary != "" && s.Standby != "" && s.Primary != s.Standby && s.Epoch != ""
}

type replicationStagingState struct {
	Version    int
	Source     ReplicationSource
	Checkpoint ReplicationCheckpoint
	Received   uint64
	Digest     [sha256.Size]byte
}

type stagedJournalBatch struct {
	Previous [sha256.Size]byte
	Batch    ReplicationJournalBatch
}

// ReplicationStaging keeps a verified checkpoint and its durably received
// journal batches until a private replica can be rebuilt from them. The
// caller must serialize access and own a dedicated directory. ReceivedCursor
// describes recoverable input only. Recover returns the materialized cursor
// after the destination has synced.
type ReplicationStaging struct {
	dir            string
	key            []byte
	state          replicationStagingState
	publicationErr error
}

const stagingStateFile = "staging.json"
const stagingCheckpointFile = "checkpoint.nds"

// CreateReplicationStaging installs an authenticated checkpoint as a new
// staging history. dir must be an existing empty directory. input is the original checkpoint stream
// and key is its encryption key. The same key protects retained journal batches.
func CreateReplicationStaging(ctx context.Context, dir string, source ReplicationSource, input io.Reader, key []byte, checkpoint ReplicationCheckpoint) (*ReplicationStaging, error) {
	if input == nil {
		return nil, ErrInvalidData
	}
	return createReplicationStaging(dir, source, key, func(dst io.Writer) (ReplicationCheckpoint, error) {
		_, err := readReplicationCheckpoint(ctx, io.TeeReader(input, dst), key, checkpoint, checkpointValidationVisitor{})
		return checkpoint, err
	})
}

// ReceiveReplicationStaging verifies an encrypted peer checkpoint and stores it
// with the destination's installation key. transferKey is a per-transfer key.
// The authenticated manifest describes the exact incoming envelope.
func ReceiveReplicationStaging(ctx context.Context, dir string, source ReplicationSource, input io.Reader, transferKey, localKey []byte, expected ReplicationCheckpoint) (*ReplicationStaging, error) {
	if input == nil || len(transferKey) != SnapshotEncryptionKeySize {
		return nil, ErrInvalidData
	}
	return createReplicationStaging(dir, source, localKey, func(dst io.Writer) (ReplicationCheckpoint, error) {
		incoming := sha256.New()
		decoded, err := openSnapshotStream(io.TeeReader(input, incoming), transferKey)
		if err != nil {
			return ReplicationCheckpoint{}, err
		}
		retained := sha256.New()
		output := io.MultiWriter(dst, retained)
		var envelope *snapshotEnvelopeWriter
		if len(localKey) != 0 {
			envelope, err = newSnapshotEnvelopeWriterForSuite(output, localKey, snapshotEnvelopeSuiteXChaCha20Poly1305)
			if err != nil {
				return ReplicationCheckpoint{}, err
			}
			output = envelope
		}
		stream, err := openReplicationCheckpoint(io.TeeReader(decoded, output), nil)
		if err != nil {
			return ReplicationCheckpoint{}, err
		}
		metadata, err := readSnapshot(ctx, stream, checkpointValidationVisitor{}, nil, materializedSnapshotRecordSize)
		if err != nil {
			return ReplicationCheckpoint{}, err
		}
		var digest [sha256.Size]byte
		incoming.Sum(digest[:0])
		if digest != expected.SHA256 || metadata.Sequence != expected.Sequence {
			return ReplicationCheckpoint{}, fmt.Errorf("replication checkpoint does not match the source sequence or digest")
		}
		if envelope != nil {
			if err := envelope.Finish(); err != nil {
				return ReplicationCheckpoint{}, err
			}
		}
		result := ReplicationCheckpoint{Sequence: metadata.Sequence}
		retained.Sum(result.SHA256[:0])
		return result, nil
	})
}

func createReplicationStaging(dir string, source ReplicationSource, key []byte, receive func(io.Writer) (ReplicationCheckpoint, error)) (*ReplicationStaging, error) {
	if dir == "" || !source.valid() {
		return nil, ErrInvalidData
	}
	contents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	if len(contents) != 0 {
		return nil, fmt.Errorf("replication staging requires an empty directory")
	}
	if err := syncDir(filepath.Dir(filepath.Clean(dir))); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, stagingCheckpointFile)
	var checkpoint ReplicationCheckpoint
	if err := saveSnapshotFile(path, func(dst io.Writer) error {
		var err error
		checkpoint, err = receive(dst)
		return err
	}); err != nil {
		return nil, err
	}
	staging := &ReplicationStaging{dir: dir, key: append([]byte(nil), key...)}
	state := replicationStagingState{
		Version: 1, Source: source, Checkpoint: checkpoint, Received: checkpoint.Sequence, Digest: checkpoint.SHA256,
	}
	if err := staging.publish(state); err != nil {
		return nil, err
	}
	return staging, nil
}

// OpenReplicationStaging reopens the durable receive cursor for the named
// source. Recover independently verifies the checkpoint and all batches before
// certifying a rebuilt store. A different epoch requires new staging.
func OpenReplicationStaging(dir string, source ReplicationSource, key []byte) (*ReplicationStaging, error) {
	raw, err := os.ReadFile(filepath.Join(dir, stagingStateFile))
	if err != nil {
		return nil, err
	}
	staging := &ReplicationStaging{dir: dir, key: append([]byte(nil), key...)}
	if err := json.Unmarshal(raw, &staging.state); err != nil {
		return nil, err
	}
	state := staging.state
	if !source.valid() || state.Source != source || state.Version != 1 || state.Received < state.Checkpoint.Sequence {
		return nil, fmt.Errorf("replication staging state does not match source history")
	}
	// Check the checkpoint key before accepting any new batches. Otherwise
	// an incorrect key could make the new tail unreadable with the original.
	checkpoint, err := os.Open(filepath.Join(dir, stagingCheckpointFile))
	if err != nil {
		return nil, err
	}
	defer checkpoint.Close()
	buffered, err := openReplicationCheckpoint(checkpoint, key)
	if err != nil {
		return nil, err
	}
	metadata, err := readSnapshotHeader(buffered)
	if err != nil {
		return nil, err
	}
	if metadata.Sequence != state.Checkpoint.Sequence {
		return nil, fmt.Errorf("replication staging checkpoint sequence does not match durable state")
	}
	// On an in-process reopen after an uncertain directory sync, a visible
	// rename is not necessarily durable yet.
	if err := syncDir(dir); err != nil {
		return nil, err
	}
	return staging, nil
}

// ReceivedCursor returns the last journal sequence durably received. A
// standby must also materialize and verify that cut before promoting.
func (s *ReplicationStaging) ReceivedCursor() uint64 { return s.state.Received }

// Append records one authenticated batch. The source must match the installed
// checkpoint and the batch must resume at its current cursor. A crash before
// state publication leaves an ignored tail file which a retry can replace.
func (s *ReplicationStaging) Append(source ReplicationSource, batch ReplicationJournalBatch) error {
	if s.publicationErr != nil {
		return s.publicationErr
	}
	if source != s.state.Source {
		return fmt.Errorf("replication journal has a different source history")
	}
	if err := validateReplicationJournalBatch(s.state.Received, batch); err != nil {
		return err
	}
	if len(batch.Entries) == 0 {
		return nil
	}
	if _, err := os.Stat(filepath.Join(s.dir, stagingCheckpointFile)); err != nil {
		return fmt.Errorf("replication staging checkpoint unavailable: %w", err)
	}
	digest := sha256.New()
	record := stagedJournalBatch{Previous: s.state.Digest, Batch: batch}
	err := saveSnapshotFile(s.batchPath(batch.After), func(dst io.Writer) error {
		output := io.MultiWriter(dst, digest)
		if len(s.key) == 0 {
			return json.NewEncoder(output).Encode(record)
		}
		envelope, err := newSnapshotEnvelopeWriterForSuite(output, s.key, snapshotEnvelopeSuiteXChaCha20Poly1305)
		if err != nil {
			return err
		}
		if err := json.NewEncoder(envelope).Encode(record); err != nil {
			return err
		}
		return envelope.Finish()
	})
	if err != nil {
		return err
	}
	next := s.state
	next.Received = batch.Through
	digest.Sum(next.Digest[:0])
	return s.publish(next)
}

// Recover materializes staging in an empty unpublished store and returns the
// verified cut. On failure the caller must discard the partial destination.
// Staging can reconstruct the same cut after a crash without contacting the
// source, even if the previous materialization was interrupted.
func (s *ReplicationStaging) Recover(ctx context.Context, destination *BadgerEngine) (uint64, error) {
	if s.publicationErr != nil {
		return 0, s.publicationErr
	}
	checkpoint, err := s.RecoverCheckpoint(ctx, destination)
	if err != nil {
		return 0, err
	}
	cursor, digest := checkpoint, s.state.Checkpoint.SHA256
	for cursor < s.state.Received {
		previous := digest
		record, err := s.readBatch(cursor, &digest)
		if err != nil {
			return 0, err
		}
		if record.Previous != previous || record.Batch.Through <= cursor || record.Batch.Through > s.state.Received {
			return 0, fmt.Errorf("replication staging batch at %d breaks the received history", cursor)
		}
		if err := applyReplicationJournalEntries(ctx, destination, cursor, record.Batch); err != nil {
			return 0, err
		}
		cursor = record.Batch.Through
	}
	if digest != s.state.Digest {
		return 0, fmt.Errorf("replication staging history does not match the durable cursor")
	}
	if cursor != s.state.Checkpoint.Sequence {
		if err := completeReplicationJournal(ctx, destination); err != nil {
			return 0, err
		}
	}
	return cursor, nil
}

// RecoverCheckpoint installs just the verified baseline. A caller that
// has another journal paired to the baseline can resume that journal after
// its matched cursor.
func (s *ReplicationStaging) RecoverCheckpoint(ctx context.Context, destination *BadgerEngine) (uint64, error) {
	if s.publicationErr != nil {
		return 0, s.publicationErr
	}
	snapshot, err := os.Open(filepath.Join(s.dir, stagingCheckpointFile))
	if err != nil {
		return 0, err
	}
	defer snapshot.Close()
	if _, err := InstallReplicationCheckpoint(ctx, destination, snapshot, s.key, s.state.Checkpoint); err != nil {
		return 0, err
	}
	return s.state.Checkpoint.Sequence, nil
}

func (s *ReplicationStaging) batchPath(after uint64) string {
	return filepath.Join(s.dir, strconv.FormatUint(after, 10)+".batch")
}

func (s *ReplicationStaging) publish(next replicationStagingState) error {
	err := saveSnapshotFile(filepath.Join(s.dir, stagingStateFile), func(dst io.Writer) error {
		return json.NewEncoder(dst).Encode(next)
	})
	if err != nil {
		// A directory sync can fail after rename. Reopen before retrying so
		// an uncertain publication cannot overwrite a now-referenced batch.
		s.publicationErr = fmt.Errorf("replication staging must reopen after publication failure: %w", err)
		return s.publicationErr
	}
	s.state = next
	return nil
}

func (s *ReplicationStaging) readBatch(after uint64, sum *[sha256.Size]byte) (stagedJournalBatch, error) {
	file, err := os.Open(s.batchPath(after))
	if err != nil {
		return stagedJournalBatch{}, err
	}
	defer file.Close()
	digest := sha256.New()
	src, err := openSnapshotStream(io.TeeReader(file, digest), s.key)
	if err != nil {
		return stagedJournalBatch{}, err
	}
	decoder := json.NewDecoder(src)
	var record stagedJournalBatch
	if err := decoder.Decode(&record); err != nil {
		return stagedJournalBatch{}, err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return stagedJournalBatch{}, errors.Join(fmt.Errorf("invalid trailing bytes in replication staging batch"), err)
	}
	digest.Sum(sum[:0])
	return record, nil
}
