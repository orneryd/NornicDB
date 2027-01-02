package replication

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	haNativeChunkBytes = 256 << 10
	haNativeBatchBytes = 24 << 20
	haNativeStateFile  = "received.json"
)

type haNativeOperation uint8

const (
	haNativeBegin haNativeOperation = iota + 1
	haNativeData
	haNativeSeal
	haNativeJournal
)

type haNativeRequest struct {
	Operation       haNativeOperation
	Source          storage.ReplicationSource
	Offset          int64
	Data            []byte
	Key             []byte
	Checkpoint      storage.ReplicationCheckpoint
	ProjectionEpoch string
	ProjectionFloor uint64
	Reseed          string
	Batch           storage.ReplicationJournalBatch
}

type haNativeResponse struct {
	Received           uint64
	CheckpointRequired bool
	Error              string
	Retry              bool
}

type haNativeState struct {
	Source          storage.ReplicationSource
	Stage           string
	ProjectionEpoch string
	ProjectionFloor uint64
	Reseed          string
}

type haNativeIncoming struct {
	source storage.ReplicationSource
	file   *os.File
	offset int64
}

type haNativeReplica struct {
	engine          *storage.WALEngine
	root            string
	key             []byte
	projectionEpoch string

	mu       sync.Mutex // owns temporary input and the published receive cursor
	incoming *haNativeIncoming
	state    haNativeState
	stage    *storage.ReplicationStaging
}

func newHANativeReplica(base storage.Engine, config *Config, key []byte) *haNativeReplica {
	if config.HAStandby.RoleStateDir == "" ||
		(config.ReplicationSecret == "" && !(config.TLS.Enabled && config.TLS.VerifyClient)) {
		return nil
	}
	// The source is the journal owner, even through an embedding decorator.
	for base != nil {
		if engine, ok := base.(*storage.WALEngine); ok {
			return &haNativeReplica{engine: engine, root: filepath.Join(config.HAStandby.RoleStateDir, "ha-native"), key: append([]byte(nil), key...), projectionEpoch: uuid.NewString()}
		}
		wrapper, ok := base.(storage.EngineUnwrapper)
		if !ok {
			break
		}
		inner := wrapper.GetInnerEngine()
		if inner == base {
			break
		}
		base = inner
	}
	return nil
}

func (r *HAStandbyReplicator) streamHANativeLoop(ctx context.Context) {
	interval := min(r.config.HAStandby.HeartbeatInterval, r.config.HAStandby.WALBatchTimeout)
	if r.config.HAStandby.SyncMode == SyncAsync {
		// Native archives have their own durable batch. Coalesce that work
		// in async mode instead of syncing beside every small graph batch.
		interval = r.config.HAStandby.HeartbeatInterval
		if interval < 250*time.Millisecond {
			interval = 250 * time.Millisecond
		}
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var source storage.ReplicationSource
	var cursor uint64
	var snapshotGeneration int64
	var sourceIdentity string
	var sourceReseed string
	var conn *ClusterConnection
	var nextDial time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		r.mu.RLock()
		transport, _ := r.transport.(*ClusterTransport)
		peer, reseed := r.nativePeerID, r.peerReseed
		r.mu.RUnlock()
		if peer == "" || transport == nil {
			continue
		}
		if conn == nil || !conn.IsConnected() {
			r.setNativeReceive(peer, "", 0, false)
			if time.Now().Before(nextDial) {
				continue
			}
			nextDial = time.Now().Add(r.config.HAStandby.HeartbeatInterval)
			peerAddress := r.config.HAStandby.PeerAddr
			var err error
			conn, err = transport.connect(ctx, peerAddress, "\x00ha-native:"+peerAddress)
			if err != nil {
				r.config.logPrintf(ctx, slog.LevelWarn, "[HA] Connect native replication: %v", err)
				continue
			}
			// A new connection may be serving a replacement standby store.
			source = storage.ReplicationSource{}
		}
		generation, _ := r.native.engine.GetSnapshotStats()
		identity := r.native.engine.ReplicationJournalIdentity()
		if identity == "" {
			continue
		}
		if source.Epoch == "" || source.Standby != peer || snapshotGeneration != generation || sourceIdentity != identity || (reseed != "" && reseed != sourceReseed) {
			source = storage.ReplicationSource{Primary: r.config.NodeID, Standby: peer, Epoch: uuid.NewString()}
			var err error
			r.setNativeReceive(peer, identity, 0, false)
			cursor, err = r.sendHANativeCheckpoint(ctx, conn, source, identity, reseed)
			if err != nil {
				if !errors.Is(err, ErrNotReady) {
					r.config.logPrintf(ctx, slog.LevelWarn, "[HA] Native checkpoint transfer: %v", err)
				}
				source = storage.ReplicationSource{}
				continue
			}
			r.setNativeReceive(peer, identity, cursor, true)
			snapshotGeneration, sourceIdentity, sourceReseed = generation, identity, reseed
		}
		if r.native.engine.ReplicationJournalSequence() == cursor {
			continue
		}
		batch, err := r.native.engine.ReadReplicationJournal(ctx, cursor, r.config.HAStandby.WALBatchSize, haNativeBatchBytes)
		if errors.Is(err, storage.ErrReplicationCheckpointRequired) {
			source = storage.ReplicationSource{}
			continue
		}
		if err != nil {
			r.config.logPrintf(ctx, slog.LevelWarn, "[HA] Read native journal: %v", err)
			continue
		}
		if len(batch.Entries) == 0 || r.native.engine.ReplicationJournalIdentity() != sourceIdentity {
			continue
		}
		reply, err := sendHANative(ctx, conn, haNativeRequest{Operation: haNativeJournal, Source: source, Batch: batch})
		if err != nil {
			if !errors.Is(err, ErrNotReady) {
				r.config.logPrintf(ctx, slog.LevelWarn, "[HA] Native journal transfer: %v", err)
			}
		} else if reply.CheckpointRequired {
			source = storage.ReplicationSource{}
		} else if reply.Received == batch.Through {
			cursor = reply.Received
			r.setNativeReceive(peer, sourceIdentity, cursor, true)
		}
	}
}

func (r *HAStandbyReplicator) setNativeReceive(peer, identity string, sequence uint64, ready bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nativePeerID == peer {
		r.nativeIdentity, r.nativeReceived, r.nativeReady = identity, sequence, ready
	}
}

func (r *HAStandbyReplicator) waitForNativeAck(ctx context.Context, sequence uint64) error {
	timer := time.NewTicker(5 * time.Millisecond)
	defer timer.Stop()
	for {
		r.mu.RLock()
		known, peer := r.nativePeerKnown, r.nativePeerID
		identity, ready, received := r.nativeIdentity, r.nativeReady, r.nativeReceived
		r.mu.RUnlock()
		if known && peer == "" {
			// Mixed-version pairs retain their existing graph ACK protocol.
			// They have no native checkpoint authority for promotion.
			return nil
		}
		if known && peer != "" && ready && received >= sequence && r.native.engine.ReplicationJournalIdentity() == identity {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("native standby did not durably receive sequence %d: %w", sequence, ctx.Err())
		case <-r.work.Context().Done():
			return ErrClosed
		case <-timer.C:
		}
	}
}

func (r *HAStandbyReplicator) checkNativeSchemaLeader() error {
	if r.work.Closing() {
		return ErrClosed
	}
	if !r.IsLeader() {
		return ErrStandbyMode
	}
	return nil
}

func (r *HAStandbyReplicator) waitForNativeSchemaAck(ctx context.Context, sequence uint64) error {
	wait, cancel := context.WithTimeout(ctx, r.quorumWaitTimeout(0))
	defer cancel()
	return r.waitForNativeAck(wait, sequence)
}

func sendHANative(ctx context.Context, conn *ClusterConnection, request haNativeRequest) (*haNativeResponse, error) {
	reply, err := exchangeClusterRPC[haNativeResponse](conn, ctx, clusterMsgHANative, request, "native HA", "native HA")
	if err != nil {
		return nil, err
	}
	if reply.Retry {
		return nil, ErrNotReady
	}
	if reply.Error != "" {
		return nil, errors.New(reply.Error)
	}
	return reply, nil
}

type haNativeCheckpointWriter struct {
	ctx    context.Context
	conn   *ClusterConnection
	source storage.ReplicationSource
	offset int64
}

func (w *haNativeCheckpointWriter) Write(p []byte) (int, error) {
	total := 0
	for len(p) != 0 {
		count := len(p)
		if count > haNativeChunkBytes {
			count = haNativeChunkBytes
		}
		_, err := sendHANative(w.ctx, w.conn, haNativeRequest{Operation: haNativeData, Source: w.source, Offset: w.offset, Data: p[:count]})
		if err != nil {
			return total, err
		}
		w.offset += int64(count)
		total += count
		p = p[count:]
	}
	return total, nil
}

func (r *HAStandbyReplicator) sendHANativeCheckpoint(ctx context.Context, conn *ClusterConnection, source storage.ReplicationSource, identity, reseed string) (uint64, error) {
	if err := requireSingleNativeHAStore(filepath.Dir(r.native.root)); err != nil {
		return 0, err
	}
	key := make([]byte, storage.SnapshotEncryptionKeySize)
	if _, err := rand.Read(key); err != nil {
		return 0, err
	}
	writer := &haNativeCheckpointWriter{ctx: ctx, conn: conn, source: source}
	output := bufio.NewWriterSize(writer, haNativeChunkBytes)
	floor, checkpoint, err := r.writePairedCheckpoint(ctx, output, key, func() error {
		_, err := sendHANative(ctx, conn, haNativeRequest{Operation: haNativeBegin, Source: source})
		return err
	})
	if err != nil {
		return 0, err
	}
	if err := output.Flush(); err != nil {
		return 0, err
	}
	if r.native.engine.ReplicationJournalIdentity() != identity {
		return 0, storage.ErrReplicationCheckpointRequired
	}
	reply, err := sendHANative(ctx, conn, haNativeRequest{
		Operation: haNativeSeal, Source: source, Offset: writer.offset, Key: key, Checkpoint: checkpoint,
		ProjectionEpoch: r.native.projectionEpoch, ProjectionFloor: floor, Reseed: reseed,
	})
	if err != nil {
		return 0, err
	}
	if reply.Received != checkpoint.Sequence {
		return 0, fmt.Errorf("standby did not confirm native checkpoint %d", checkpoint.Sequence)
	}
	return reply.Received, nil
}

func (r *HAStandbyReplicator) writePairedCheckpoint(ctx context.Context, dst io.Writer, key []byte, beginTransfer func() error) (uint64, storage.ReplicationCheckpoint, error) {
	adapter, ok := r.storage.(*StorageAdapter)
	if !ok {
		return 0, storage.ReplicationCheckpoint{}, ErrNotReady
	}

	// Reject cuts that overlap projected writes. Never hold nativeCutMu across
	// the native snapshot pin, since prepared writers already hold admission.
	r.nativeCutMu.Lock()
	epoch, active := r.nativeApplyEpoch, r.nativeApplies
	r.nativeCutMu.Unlock()
	if active != 0 {
		return 0, storage.ReplicationCheckpoint{}, ErrNotReady
	}
	if err := adapter.FlushWAL(); err != nil {
		return 0, storage.ReplicationCheckpoint{}, err
	}
	var floor uint64
	checkpoint, err := r.native.engine.WriteReplicationCheckpointAtPin(ctx, dst, storage.SnapshotOptions{EncryptionKey: key}, func() error {
		r.nativeCutMu.Lock()
		if r.nativeApplyEpoch != epoch || r.nativeApplies != 0 {
			r.nativeCutMu.Unlock()
			return ErrNotReady
		}
		var err error
		floor, err = adapter.GetWALPosition()
		r.nativeCutMu.Unlock()
		if err != nil {
			return err
		}
		return beginTransfer()
	})
	return floor, checkpoint, err
}

func (r *HAStandbyReplicator) handleHANativeMessage(ctx context.Context, peer string, msg *ClusterMessage) (*ClusterMessage, error) {
	var request haNativeRequest
	if err := storage.DecodeCommandPayload(msg.Payload, &request); err != nil {
		return nil, err
	}
	release, accepted := r.enter()
	if !accepted {
		return nil, ErrClosed
	}
	defer release()
	r.native.mu.Lock()
	defer r.native.mu.Unlock()
	r.promoteMu.Lock()
	if !r.canReseed() ||
		peer == "" || peer != request.Source.Primary || request.Source.Standby != r.config.NodeID ||
		request.Source.Primary == request.Source.Standby || request.Source.Epoch == "" {
		r.promoteMu.Unlock()
		return nil, fmt.Errorf("native HA request does not match the standby and authenticated source")
	}
	transitioning := r.promoting != nil || r.reseeding
	r.promoteMu.Unlock()

	var reply haNativeResponse
	if transitioning {
		reply.Retry = true
	} else {
		var err error
		reply, err = r.native.receive(ctx, request)
		if err != nil {
			reply.Error = err.Error()
		}
	}
	payload, err := storage.EncodeCommandPayload(reply)
	if err != nil {
		return nil, err
	}
	return &ClusterMessage{Type: clusterMsgHANativeResponse, Payload: payload}, nil
}

func (n *haNativeReplica) close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.discardIncoming()
}

func (n *haNativeReplica) discardIncoming() error {
	if n.incoming == nil {
		return nil
	}
	file := n.incoming.file
	n.incoming = nil
	return errors.Join(file.Close(), os.Remove(file.Name()))
}

// receive runs with n.mu held to serialize updates to the durable archive.
func (n *haNativeReplica) receive(ctx context.Context, request haNativeRequest) (haNativeResponse, error) {
	switch request.Operation {
	case haNativeBegin:
		if err := n.discardIncoming(); err != nil {
			return haNativeResponse{}, err
		}
		if err := os.MkdirAll(n.root, 0700); err != nil {
			return haNativeResponse{}, err
		}
		if err := storage.SyncDir(filepath.Dir(n.root)); err != nil {
			return haNativeResponse{}, err
		}
		if err := n.pruneIncompleteStages(); err != nil {
			return haNativeResponse{}, err
		}
		file, err := os.OpenFile(filepath.Join(n.root, "incoming.ndse"), os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0600)
		if err != nil {
			return haNativeResponse{}, err
		}
		n.incoming = &haNativeIncoming{source: request.Source, file: file}
	case haNativeData:
		incoming := n.incoming
		if incoming == nil || incoming.source != request.Source || incoming.offset != request.Offset || len(request.Data) == 0 || len(request.Data) > haNativeChunkBytes {
			return haNativeResponse{}, fmt.Errorf("invalid native checkpoint chunk")
		}
		count, err := incoming.file.Write(request.Data)
		incoming.offset += int64(count)
		if err != nil {
			return haNativeResponse{}, errors.Join(err, n.discardIncoming())
		}
	case haNativeSeal:
		return n.finishCheckpoint(ctx, request)
	case haNativeJournal:
		return n.receiveJournal(request)
	default:
		return haNativeResponse{}, fmt.Errorf("unknown native HA operation")
	}
	return haNativeResponse{}, nil
}

func (n *haNativeReplica) finishCheckpoint(ctx context.Context, request haNativeRequest) (reply haNativeResponse, outcome error) {
	incoming := n.incoming
	if incoming == nil || incoming.source != request.Source || incoming.offset != request.Offset {
		return reply, fmt.Errorf("invalid native checkpoint completion")
	}
	defer func() { outcome = errors.Join(outcome, n.discardIncoming()) }()
	if _, err := incoming.file.Seek(0, io.SeekStart); err != nil {
		return reply, err
	}
	dir, err := os.MkdirTemp(n.root, "stage-")
	if err != nil {
		return reply, err
	}
	stage, err := storage.ReceiveReplicationStaging(ctx, dir, request.Source, incoming.file, request.Key, n.key, request.Checkpoint)
	if err != nil {
		return reply, errors.Join(err, os.RemoveAll(dir))
	}
	state := haNativeState{
		Source: request.Source, Stage: filepath.Base(dir), ProjectionEpoch: request.ProjectionEpoch,
		ProjectionFloor: request.ProjectionFloor, Reseed: request.Reseed,
	}
	if err := persistHAFile(n.root, haNativeStateFile, state); err != nil {
		// Rename may have succeeded even if syncing the directory did not.
		n.stage, n.state = nil, haNativeState{}
		return reply, err
	}
	n.stage, n.state = stage, state
	if err := n.pruneIncompleteStages(); err != nil {
		return reply, err
	}
	return haNativeResponse{Received: stage.ReceivedCursor()}, nil
}

func (n *haNativeReplica) loadState() (haNativeState, error) {
	raw, err := os.ReadFile(filepath.Join(n.root, haNativeStateFile))
	if err != nil {
		return haNativeState{}, err
	}
	var state haNativeState
	if err := json.Unmarshal(raw, &state); err != nil {
		return haNativeState{}, err
	}
	if !strings.HasPrefix(state.Stage, "stage-") || state.Stage != filepath.Base(state.Stage) {
		return haNativeState{}, fmt.Errorf("invalid native HA stage name")
	}
	return state, nil
}

func (n *haNativeReplica) pruneIncompleteStages() error {
	current, err := n.loadState()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	entries, err := os.ReadDir(n.root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "stage-") && entry.Name() != current.Stage {
			if err := os.RemoveAll(filepath.Join(n.root, entry.Name())); err != nil {
				return err
			}
		}
	}
	return storage.SyncDir(n.root)
}

func (n *haNativeReplica) receiveJournal(request haNativeRequest) (haNativeResponse, error) {
	if n.stage == nil {
		state, err := n.loadState()
		if errors.Is(err, os.ErrNotExist) {
			return haNativeResponse{CheckpointRequired: true}, nil
		}
		if err != nil {
			return haNativeResponse{}, err
		}
		if state.Source != request.Source {
			return haNativeResponse{CheckpointRequired: true}, nil
		}
		stage, err := storage.OpenReplicationStaging(filepath.Join(n.root, state.Stage), state.Source, n.key)
		if err != nil {
			return haNativeResponse{}, err
		}
		n.stage, n.state = stage, state
	}
	if n.state.Source != request.Source {
		return haNativeResponse{CheckpointRequired: true}, nil
	}
	// A lost reply must never reapply the already staged batch. The exact
	// source epoch anchors the cursor; a mismatch forces snapshot bootstrap.
	if request.Batch.Through <= n.stage.ReceivedCursor() {
		return haNativeResponse{Received: n.stage.ReceivedCursor()}, nil
	}
	if request.Batch.After != n.stage.ReceivedCursor() {
		return haNativeResponse{CheckpointRequired: true}, nil
	}
	if err := n.stage.Append(request.Source, request.Batch); err != nil {
		n.stage, n.state = nil, haNativeState{}
		return haNativeResponse{}, err
	}
	return haNativeResponse{Received: n.stage.ReceivedCursor()}, nil
}
