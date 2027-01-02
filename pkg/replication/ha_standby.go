package replication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/errors/compose"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// HAStandbyReplicator implements hot standby replication between 2 nodes.
// One node is primary (accepts writes), the other is standby (receives WAL).
// Supports automatic failover when primary fails.
type HAStandbyReplicator struct {
	config  *Config
	storage Storage
	native  *haNativeReplica

	mu       sync.RWMutex
	starting *lifecycle.OnceCompletion // the current start attempt; a retry is a new attempt
	work     lifecycle.WorkLifetime    // admission-free stop signal and outcomes of this replicator

	// Role state
	role       string // "primary", "standby" or "fenced" (protected by mu)
	isPrimary  atomic.Bool
	isPromoted atomic.Bool

	// promoting is the in-flight Promote, if any (protected by promoteMu).
	promoteMu           sync.Mutex
	promoting           *lifecycle.OnceCompletion // the current promotion; a retry is a new attempt
	reseeding           bool
	reseededProjection  *haReseedState
	reseedNeedsRecovery bool
	nativeCutMu         sync.Mutex
	nativeApplies       int
	nativeApplyEpoch    uint64

	// Primary-side state
	walStreamer *WALStreamer
	standbyConn PeerConnection
	// Last successful standby heartbeat. A failed or disconnected heartbeat
	// keeps the contact timestamp but refreshes lag against the current WAL.
	lastStandbyPos     uint64
	lastStandbyContact time.Time
	nativePeerID       string
	nativePeerKnown    bool
	nativeReady        bool
	nativeReceived     uint64
	nativeIdentity     string
	peerReseed         string
	standbyReseed      string

	// Standby-side state
	walApplier     *WALApplier
	primaryConn    PeerConnection
	lastPrimaryHB  time.Time
	primaryHealthy atomic.Bool

	// Shared state
	started atomic.Bool

	// metrics is the Plan-04-06 observation seam (D-15a per-event role
	// updates + per-peer lag/RTT/last_contact). nil-safe — production code
	// injects via SetReplicatorMetrics; existing tests work unchanged.
	metrics metricsHolder

	// Transport for peer communication
	transport Transport
}

// Transport is the interface for peer-to-peer communication.
// This allows mocking in tests.
type Transport interface {
	// Connect establishes a connection to a peer.
	Connect(ctx context.Context, addr string) (PeerConnection, error)

	// Listen starts accepting connections from peers.
	Listen(ctx context.Context, addr string, handler ConnectionHandler) error

	// Close shuts down the transport.
	Close() error
}

// PeerConnection represents a connection to a peer node.
type PeerConnection interface {
	// SendWALBatch sends a batch of WAL entries to the peer.
	SendWALBatch(ctx context.Context, entries []*WALEntry) (*WALBatchResponse, error)

	// SendHeartbeat sends a heartbeat to the peer.
	SendHeartbeat(ctx context.Context, req *HeartbeatRequest) (*HeartbeatResponse, error)

	// SendFence sends a fence request to prevent split-brain.
	SendFence(ctx context.Context, req *FenceRequest) (*FenceResponse, error)

	// SendPromote notifies the peer to prepare for promotion.
	SendPromote(ctx context.Context, req *PromoteRequest) (*PromoteResponse, error)

	// SendRaftVote sends a Raft vote request and returns the response.
	SendRaftVote(ctx context.Context, req *RaftVoteRequest) (*RaftVoteResponse, error)

	// SendRaftAppendEntries sends Raft append entries and returns the response.
	SendRaftAppendEntries(ctx context.Context, req *RaftAppendEntriesRequest) (*RaftAppendEntriesResponse, error)

	// Close closes the connection.
	Close() error

	// IsConnected returns true if the connection is active.
	IsConnected() bool
}

// RaftVoteRequest is a Raft RequestVote RPC request.
type RaftVoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

// RaftVoteResponse is a Raft RequestVote RPC response.
type RaftVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
	VoterID     string `json:"voter_id"`
}

// RaftAppendEntriesRequest is a Raft AppendEntries RPC request.
type RaftAppendEntriesRequest struct {
	Term         uint64          `json:"term"`
	LeaderID     string          `json:"leader_id"`
	LeaderAddr   string          `json:"leader_addr"`
	PrevLogIndex uint64          `json:"prev_log_index"`
	PrevLogTerm  uint64          `json:"prev_log_term"`
	Entries      []*RaftLogEntry `json:"entries"`
	LeaderCommit uint64          `json:"leader_commit"`
	CodecVersion uint32          `json:"codec_version,omitempty"`
}

// RaftAppendEntriesResponse is a Raft AppendEntries RPC response.
type RaftAppendEntriesResponse struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	MatchIndex    uint64 `json:"match_index"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
	ConflictTerm  uint64 `json:"conflict_term,omitempty"`
	ResponderID   string `json:"responder_id"`
	CodecVersion  uint32 `json:"codec_version,omitempty"`
}

// ConnectionHandler handles incoming connections. ClusterTransport calls it
// once per inbound connection, after the first message read from it has been
// verified and before that message is dispatched.
type ConnectionHandler func(conn PeerConnection)

// WALBatchResponse is the response to a WAL batch.
type WALBatchResponse struct {
	AckedPosition    uint64
	ReceivedPosition uint64
	// Durable confirms that the acknowledged prefix reached the standby's
	// storage sync boundary. Omission is an ordinary, non-durable response.
	Durable bool `json:"durable,omitempty"`
}

// HeartbeatRequest is a heartbeat message.
type HeartbeatRequest struct {
	NodeID      string
	Role        string
	WALPosition uint64
	Timestamp   int64
}

// HeartbeatResponse is the response to a heartbeat.
type HeartbeatResponse struct {
	NativeStaging bool   `msgpack:"NativeStaging,omitempty"`
	NativeReseed  string `msgpack:"NativeReseed,omitempty"`
	NodeID        string
	Role          string
	WALPosition   uint64
	Lag           int64
}

// FenceRequest requests the peer to stop accepting writes.
type FenceRequest struct {
	Reason    string
	RequestID string
}

// FenceResponse is the response to a fence request.
type FenceResponse struct {
	Fenced bool
}

// PromoteRequest notifies the peer to prepare for promotion.
type PromoteRequest struct {
	Reason string
}

// PromoteResponse is the response to a promote request.
type PromoteResponse struct {
	Ready bool
}

// NewHAStandbyReplicator creates a new HA standby replicator.
func NewHAStandbyReplicator(config *Config, storage Storage) (*HAStandbyReplicator, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	role, err := ResolveLocalHARole(config.HAStandby.RoleStateDir, config)
	if err != nil {
		return nil, err
	}
	if role == "" {
		role = config.HAStandby.Role
	}

	r := &HAStandbyReplicator{
		config:  config,
		storage: storage,
		role:    role,
	}

	r.isPrimary.Store(role == "primary")

	// Create WAL components
	r.walStreamer = NewWALStreamer(storage, config.HAStandby.WALBatchSize)
	r.walApplier = NewWALApplier(storage)

	return r, nil
}

// LifetimeContext returns the HAStandbyReplicator owner's immutable shutdown context.
func (r *HAStandbyReplicator) LifetimeContext() context.Context { return r.work.Context() }

// SetTransport sets the transport for peer communication.
//
// Safe to call before or after Start(). The chaos / partition-recovery
// tests swap transports on a running replicator to simulate network
// failure and recovery; r.mu serializes those writes against the
// connectToStandbyLoop / Listen reads of r.transport.
func (r *HAStandbyReplicator) SetTransport(t Transport) {
	r.mu.Lock()
	r.transport = t
	r.mu.Unlock()
}

// currentRole returns the role under r.mu: HandleFence and Promote change it
// while the heartbeat loop and RPC handlers read it.
func (r *HAStandbyReplicator) currentRole() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.role
}

// SetReplicatorMetrics implements MetricsAware — Plan-04-06 D-15a
// observation seam. Idempotent. Calling with nil disables observation.
func (r *HAStandbyReplicator) SetReplicatorMetrics(bag *observability.ReplicationMetrics, tracker *PeerTracker) {
	r.metrics.set(newReplicatorMetrics(bag, tracker))
}

// Start initializes and starts the HA standby replicator.
func (r *HAStandbyReplicator) Start(ctx context.Context) (startErr error) {
	r.mu.Lock()
	if r.work.Closing() {
		r.mu.Unlock()
		return ErrClosed
	}
	if attempt := r.starting; attempt != nil {
		r.mu.Unlock()
		<-attempt.Done()
		return attempt.Err()
	}
	if r.started.Load() {
		r.mu.Unlock()
		return nil
	}
	attempt := &lifecycle.OnceCompletion{}
	r.starting = attempt
	r.started.Store(true)
	r.mu.Unlock()
	release, accepted := r.enter()
	if !accepted {
		r.mu.Lock()
		r.started.Store(false)
		r.starting = nil
		r.mu.Unlock()
		attempt.Do(func() error { return ErrClosed })
		return ErrClosed
	}
	defer func() {
		r.mu.Lock()
		if startErr != nil {
			r.started.Store(false)
		}
		r.starting = nil
		r.mu.Unlock()
		attempt.Do(func() error { return startErr })
		release()
	}()
	// Initialization observes its caller; running work belongs to the
	// immutable context created before this replicator was published.
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.work.Closing() {
		return ErrClosed
	}

	// Use default transport if not set. r.mu serializes against any
	// concurrent SetTransport (chaos tests do this on a running
	// replicator to simulate network failures).
	r.mu.Lock()
	if r.transport == nil {
		transport, err := NewDefaultTransportFromConfig(r.config)
		if err != nil {
			r.mu.Unlock()
			return localizedError(localization.ReplicationHAInitTransportFailed(err), err)
		}
		r.transport = transport
	}
	r.mu.Unlock()

	r.config.logPrintf(ctx, slog.LevelInfo, "[HA] Starting in role=%s peer=%s sync_mode=%s wal_batch_size=%d wal_batch_timeout=%s",
		r.currentRole(),
		r.config.HAStandby.PeerAddr,
		r.config.HAStandby.SyncMode,
		r.config.HAStandby.WALBatchSize,
		r.config.HAStandby.WALBatchTimeout,
	)
	if r.work.Closing() {
		return ErrClosed
	}

	ctx = r.work.Context()
	if r.isPrimary.Load() {
		if err := r.startPrimary(ctx); err != nil {
			r.started.Store(false)
			return localizedError(localization.ReplicationHAStartPrimaryFailed(err), err)
		}
	} else {
		if err := r.startStandby(ctx); err != nil {
			r.started.Store(false)
			return localizedError(localization.ReplicationHAStartStandbyFailed(err), err)
		}
	}

	role := r.currentRole()
	r.config.logPrintf(ctx, slog.LevelInfo, "[HA] Started as %s, peer: %s", role, r.config.HAStandby.PeerAddr)

	// Plan 04-06-03 D-15a: emit initial role gauge at the same lifecycle
	// log site that announces start-up. HA primary maps to "leader",
	// standby maps to "standby".
	roleStr := "standby"
	if role == "primary" {
		roleStr = "leader"
	}
	r.metrics.get().observeRoleTransition(roleStr, 0, 0, 0)

	return nil
}

// startPrimary starts the primary node.
func (r *HAStandbyReplicator) startPrimary(ctx context.Context) error {
	// Connect to standby
	r.goWork(func() { r.connectToStandbyLoop(ctx) })

	// Start WAL streaming
	r.goWork(func() { r.streamWALLoop(ctx) })
	if r.native != nil {
		r.goWork(func() { r.streamHANativeLoop(ctx) })
	}

	// Start heartbeat
	r.goWork(func() { r.primaryHeartbeatLoop(ctx) })

	return nil
}

// startStandby starts the standby node.
func (r *HAStandbyReplicator) startStandby(ctx context.Context) error {
	// Start listening for incoming connections
	r.goWork(func() { r.listenForPrimary(ctx) })

	// Start primary health monitoring
	r.goWork(func() { r.monitorPrimaryHealth(ctx) })

	return nil
}

// connectToStandbyLoop continuously tries to connect to the standby.
func (r *HAStandbyReplicator) connectToStandbyLoop(ctx context.Context) {

	backoff := r.config.HAStandby.ReconnectInterval

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.work.Context().Done():
			return
		default:
		}

		r.mu.RLock()
		current := r.standbyConn
		r.mu.RUnlock()
		if current != nil && current.IsConnected() {
			time.Sleep(r.config.HAStandby.HeartbeatInterval)
			continue
		}

		r.config.logPrintf(ctx, slog.LevelInfo, "[HA Primary] Connecting to standby: %s", r.config.HAStandby.PeerAddr)

		r.mu.RLock()
		transport := r.transport
		r.mu.RUnlock()
		conn, err := transport.Connect(ctx, r.config.HAStandby.PeerAddr)
		if err != nil {
			r.config.logPrintf(ctx, slog.LevelWarn, "[HA Primary] Failed to connect to standby: %v", err)
			time.Sleep(backoff)
			backoff = min(backoff*2, r.config.HAStandby.MaxReconnectBackoff)
			continue
		}

		r.mu.Lock()
		r.standbyConn = conn
		// The native transfer runs on a different TCP connection. A
		// projected-WAL reconnect must not discard its durable receipt.
		r.nativePeerKnown = false
		r.mu.Unlock()

		backoff = r.config.HAStandby.ReconnectInterval
		r.config.logPrintf(ctx, slog.LevelInfo, "[HA Primary] Connected to standby")
	}
}

// streamWALLoop continuously streams WAL to standby.
func (r *HAStandbyReplicator) streamWALLoop(ctx context.Context) {

	ticker := time.NewTicker(r.config.HAStandby.WALBatchTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.work.Context().Done():
			return
		case <-ticker.C:
			r.streamPendingWAL(ctx)
		}
	}
}

// streamPendingWAL sends pending WAL entries to standby.
func (r *HAStandbyReplicator) streamPendingWAL(ctx context.Context) {
	r.mu.RLock()
	conn := r.standbyConn
	nativePeer := r.native != nil && r.nativePeerID != ""
	r.mu.RUnlock()

	if conn == nil || !conn.IsConnected() {
		return
	}

	entries, err := r.walStreamer.GetPendingEntries(r.config.HAStandby.WALBatchSize)
	if err != nil || len(entries) == 0 {
		return
	}

	requireDurable := r.config.HAStandby.SyncMode == SyncQuorum
	if requireDurable || nativePeer {
		// The journal window owns shared, immutable entry pointers.
		marked := make([]WALEntry, len(entries))
		entries = append([]*WALEntry(nil), entries...)
		for i, entry := range entries {
			marked[i] = *entry
			marked[i].RequireDurable = requireDurable
			if nativePeer {
				marked[i].ProjectionEpoch = r.native.projectionEpoch
			}
			entries[i] = &marked[i]
		}
	}
	resp, err := conn.SendWALBatch(ctx, entries)
	if err != nil {
		r.config.logPrintf(ctx, slog.LevelError, "[HA Primary] Failed to send WAL batch: %v", err)
		return
	}
	if resp == nil || (requireDurable && !resp.Durable) {
		return
	}
	for _, entry := range entries {
		if resp.AckedPosition == entry.Position {
			r.walStreamer.AcknowledgeBatch(entries, resp.AckedPosition)
			return
		}
	}
}

// primaryHeartbeatLoop sends heartbeats to standby.
func (r *HAStandbyReplicator) primaryHeartbeatLoop(ctx context.Context) {

	ticker := time.NewTicker(r.config.HAStandby.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.work.Context().Done():
			return
		case <-ticker.C:
			r.sendHeartbeat(ctx)
		}
	}
}

// sendHeartbeat sends a heartbeat to the peer.
func (r *HAStandbyReplicator) sendHeartbeat(ctx context.Context) {
	r.mu.RLock()
	conn := r.standbyConn
	lastPos := r.lastStandbyPos
	lastContact := r.lastStandbyContact
	r.mu.RUnlock()

	walPos, err := r.storage.GetWALPosition()
	if err != nil {
		r.config.logPrintf(ctx, slog.LevelWarn, "[HA Primary] Failed to read WAL position for heartbeat: %v", err)
		return
	}
	if conn == nil || !conn.IsConnected() {
		// A never-connected standby still needs a series so the stale-contact
		// alert can fire. A zero timestamp means no successful contact yet.
		r.observePrimaryPeerLag(walPos, lastPos, lastContact)
		return
	}

	req := &HeartbeatRequest{
		NodeID:      r.config.NodeID,
		Role:        r.currentRole(),
		WALPosition: walPos,
		Timestamp:   time.Now().UnixNano(),
	}

	started := time.Now()
	resp, err := conn.SendHeartbeat(ctx, req)
	if err != nil || resp == nil {
		if err == nil {
			err = fmt.Errorf("empty standby heartbeat response")
		}
		r.config.logPrintf(ctx, slog.LevelWarn, "[HA Primary] Heartbeat failed: %v", err)
		r.observePrimaryPeerLag(walPos, lastPos, lastContact)
		return
	}
	contact := time.Now()
	r.mu.Lock()
	r.lastStandbyPos = resp.WALPosition
	r.lastStandbyContact = contact
	peer := ""
	if resp.NativeStaging && (resp.Role == "standby" || resp.Role == "fenced") {
		peer = resp.NodeID
	}
	if r.nativePeerID != peer {
		r.nativeReady = false
	}
	r.nativePeerKnown = resp.Role == "standby" || peer != ""
	r.nativePeerID = peer
	r.peerReseed = resp.NativeReseed
	r.mu.Unlock()
	r.observePrimaryPeerLag(walPos, resp.WALPosition, contact)
	r.metrics.get().observePeerRTT(r.config.HAStandby.PeerAddr, contact.Sub(started))
}

func (r *HAStandbyReplicator) observePrimaryPeerLag(localPos, standbyPos uint64, contact time.Time) {
	lagBytes := int64(-1) // Unknown for custom storage without byte accounting.
	if measured, ok := r.walStreamer.LagBytes(); ok {
		lagBytes = measured
	}
	r.metrics.get().observePeerLag(r.config.HAStandby.PeerAddr, lagBytes, boundedWALLag(localPos, standbyPos), contact)
}

func boundedWALLag(localPos, peerPos uint64) int64 {
	if localPos <= peerPos {
		return 0
	}
	delta := localPos - peerPos
	if delta > uint64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(delta)
}

// listenForPrimary listens for incoming connections from primary.
func (r *HAStandbyReplicator) listenForPrimary(ctx context.Context) {

	// Tie listener lifetime to shutdown signal as well as parent context.
	listenCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	r.goWork(func() {
		select {
		case <-r.work.Context().Done():
			cancel()
		case <-listenCtx.Done():
		}
	})

	handler := func(conn PeerConnection) {
		r.mu.Lock()
		r.primaryConn = conn
		r.primaryHealthy.Store(true)
		r.lastPrimaryHB = time.Now()
		r.mu.Unlock()

		r.config.logPrintf(ctx, slog.LevelInfo, "[HA Standby] Primary connected")
	}

	r.mu.RLock()
	transport := r.transport
	r.mu.RUnlock()
	if err := transport.Listen(listenCtx, r.config.BindAddr, handler); err != nil {
		if listenCtx.Err() == nil {
			r.config.logPrintf(ctx, slog.LevelError, "[HA Standby] Listen error: %v", err)
		}
	}
}

// monitorPrimaryHealth monitors primary health and triggers failover.
func (r *HAStandbyReplicator) monitorPrimaryHealth(ctx context.Context) {

	ticker := time.NewTicker(r.config.HAStandby.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.work.Context().Done():
			return
		case <-ticker.C:
			r.checkPrimaryHealth(ctx)
		}
	}
}

// checkPrimaryHealth checks if primary is healthy.
func (r *HAStandbyReplicator) checkPrimaryHealth(ctx context.Context) {
	r.mu.RLock()
	lastHB := r.lastPrimaryHB
	wasHealthy := r.primaryHealthy.Load()
	r.mu.RUnlock()

	timeSinceHB := time.Since(lastHB)

	if timeSinceHB > r.config.HAStandby.FailoverTimeout {
		if wasHealthy {
			r.config.logPrintf(ctx, slog.LevelWarn, "[HA Standby] Primary appears down, last heartbeat: %v ago", timeSinceHB)
			r.primaryHealthy.Store(false)

			if r.native == nil && r.config.HAStandby.AutoFailover && !r.isPromoted.Load() {
				// monitorPrimaryHealth's admitted work enrolls this child before launch.
				r.goWork(func() {
					r.work.RecordError("", r.triggerAutoFailover(ctx))
				})
			}
		}
	}
}

// triggerAutoFailover initiates automatic promotion to primary.
func (r *HAStandbyReplicator) triggerAutoFailover(ctx context.Context) error {
	r.config.logPrintf(ctx, slog.LevelWarn, "[HA Standby] Initiating auto-failover")

	// Check before fencing: an unverified standby must not take the
	// existing primary out of service.
	if err := r.verifyPromotion(ctx); err != nil {
		r.config.logPrintf(ctx, slog.LevelWarn, "[HA Standby] Auto-failover refused: %v", err)
		return err
	}
	// Native HA requires the independent proof above. The old primary may
	// have no reachable process or surviving volume.
	if r.config.HAStandby.RoleStateDir == "" {
		if err := r.fenceOldPrimary(ctx); err != nil {
			return err
		}
	}
	if err := r.Promote(ctx); err != nil {
		r.config.logPrintf(ctx, slog.LevelError, "[HA Standby] Auto-failover failed")
		return err
	}
	r.config.logPrintf(ctx, slog.LevelInfo, "[HA Standby] Auto-failover completed, now primary")
	return nil
}

// fenceOldPrimary attempts to stop the old primary from accepting writes.
func (r *HAStandbyReplicator) fenceOldPrimary(ctx context.Context) error {
	r.mu.RLock()
	conn := r.primaryConn
	r.mu.RUnlock()

	if conn == nil {
		return fmt.Errorf("HA primary fencing: no confirmation from the old primary")
	}

	req := &FenceRequest{
		Reason:    "standby_promotion",
		RequestID: fmt.Sprintf("fence-%d", time.Now().UnixNano()),
	}

	response, err := conn.SendFence(ctx, req)
	if err != nil {
		r.config.logPrintf(ctx, slog.LevelWarn, "[HA Standby] Failed to fence old primary: %v", err)
		return fmt.Errorf("HA primary fencing: %w", err)
	}
	if response == nil || !response.Fenced {
		return fmt.Errorf("HA primary fencing: no confirmation from the old primary")
	}
	return nil
}

// standbyPromotionVerifier is the storage authority for a complete cut of
// the primary's data and schema. A WAL position or a heartbeat cannot provide
// this proof. The native StorageAdapter has no verified bootstrap cut yet.
type standbyPromotionVerifier interface {
	verifyStandbyPromotion(context.Context) error
}

// standbyPromotionAuthority independently verifies that the former
// primary cannot regain write authority. A graph checkpoint is insufficient
// to establish this fact.
type standbyPromotionAuthority interface {
	verifyStandbyPromotionAuthority(context.Context) error
}

func (r *HAStandbyReplicator) verifyPromotion(ctx context.Context) error {
	verifier, ok := r.storage.(standbyPromotionVerifier)
	if !ok {
		return fmt.Errorf("HA standby promotion refused: primary data and schema have not been verified")
	}
	if err := verifier.verifyStandbyPromotion(ctx); err != nil {
		return err
	}
	if r.config.HAStandby.RoleStateDir != "" {
		authority, ok := r.storage.(standbyPromotionAuthority)
		if !ok {
			return fmt.Errorf("HA standby promotion refused: former primary write authority has not been fenced independently")
		}
		return authority.verifyStandbyPromotionAuthority(ctx)
	}
	return nil
}

// Promote promotes this standby to primary.
//
// A manual Promote and the auto-failover goroutine can both get here; only
// one may promote, or the primary loops start twice. The others wait for it
// and return its result, so none reports success before the WAL is flushed
// and primary status is published. After a failure the next call retries.
func (r *HAStandbyReplicator) Promote(ctx context.Context) error {
	release, accepted := r.enter()
	if !accepted {
		return ErrClosed
	}
	defer release()
	if r.isPrimary.Load() {
		return nil
	}
	if err := r.verifyPromotion(ctx); err != nil {
		return err
	}

	return r.promoteTransition(ctx, nil)
}

func (r *HAStandbyReplicator) promoteTransition(ctx context.Context, activate func(context.Context) (*nativePromotionProof, error)) error {
	r.promoteMu.Lock()
	if r.currentRole() == "fenced" {
		r.promoteMu.Unlock()
		return fmt.Errorf("HA standby promotion refused: node is fenced")
	}
	if p := r.promoting; p != nil {
		r.promoteMu.Unlock()
		<-p.Done()
		return p.Err()
	}
	if r.reseeding {
		r.promoteMu.Unlock()
		return ErrNotReady
	}
	if r.isPromoted.Load() {
		r.promoteMu.Unlock()
		return nil
	}
	p := &lifecycle.OnceCompletion{}
	r.promoting = p
	r.promoteMu.Unlock()

	err := r.promote(ctx, activate)

	r.promoteMu.Lock()
	r.promoting = nil
	r.promoteMu.Unlock()
	return p.Do(func() error { return err })
}

// promote runs one promotion; Promote ensures only one runs at a time.
func (r *HAStandbyReplicator) promote(ctx context.Context, activate func(context.Context) (*nativePromotionProof, error)) error {
	// Flush any pending WAL
	if err := r.walApplier.Flush(ctx); err != nil {
		return localizedError(localization.ReplicationHAFlushWALFailed(err), err)
	}

	var proof *nativePromotionProof
	if activate != nil {
		var err error
		proof, err = activate(ctx)
		if err != nil {
			return err
		}
	}
	if err := persistLocalHARoleWithProof(r.config, "primary", proof); err != nil {
		return err
	}

	r.mu.Lock()
	r.role = "primary"
	r.mu.Unlock()

	r.isPrimary.Store(true)
	r.isPromoted.Store(true)

	r.config.logPrintf(ctx, slog.LevelInfo, "[HA] Promoted to primary")

	// Plan 04-06-03 D-15a: emit role transition at the same site that
	// emits the "Promoted to primary" log line.
	r.metrics.get().observeRoleTransition("leader", 0, 0, 0)

	// The promotion request owns the transition. The runtime owns the
	// primary loops once the durable role is published.
	return r.startPrimary(r.work.Context())
}

// Apply applies a command to storage.
func (r *HAStandbyReplicator) Apply(ctx context.Context, cmd *Command, timeout time.Duration) error {
	if err := checkApplyReadiness(r.work.Closing(), r.started.Load()); err != nil {
		return err
	}

	if !r.isPrimary.Load() {
		return ErrStandbyMode
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	// Establish the quorum deadline before normalization/acceptance. The
	// accepted owner retains this absolute deadline, not a fresh default wait.
	if r.config.HAStandby.SyncMode == SyncQuorum {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.quorumWaitTimeout(timeout))
		defer cancel()
	}
	if cmd != nil {
		if handled, err := routeLeaderEntityCommand(ctx, r.storage, r, cmd, timeout); handled || err != nil {
			return err
		}
	}
	return r.applyCommand(ctx, cmd)
}

// applyCommand executes owned intent. ctx bounds publication and ACK only:
// even an expired wait cannot suppress already-accepted native application.
func (r *HAStandbyReplicator) applyCommand(ctx context.Context, cmd *Command) error {
	if err := checkApplyReadiness(r.work.Closing(), r.started.Load()); err != nil {
		return err
	}
	if !r.isPrimary.Load() {
		return ErrStandbyMode
	}
	traceWrites := os.Getenv("NORNICDB_CLUSTER_TRACE_WRITES") != ""
	start := time.Now()

	// Quorum is the only write-ack mode that needs this command's own
	// publication receipt. Every other mode keeps the nonwaiting asynchronous
	// native result and acquires no publication wait or timer.
	if r.config.HAStandby.SyncMode != SyncQuorum {
		_, err := r.applyLocalCommand(r.work.Context(), cmd, WALQueued)
		return err
	}

	if r.walStreamer == nil {
		return ErrNotReady
	}
	publication, err := r.applyLocalCommand(ctx, cmd, WALPublished)
	applyDur := time.Since(start)
	if err != nil {
		return err
	}
	if publication.Position == 0 {
		return fmt.Errorf("replication: WALPublished requires a positive WAL position")
	}
	var target uint64
	if r.native != nil {
		target = r.native.engine.ReplicationJournalTarget()
	}
	ackStart := time.Now()
	ackErr := r.waitForReplicationAck(ctx, publication.Position)
	if ackErr == nil && r.native != nil {
		if err := r.waitForNativeAck(ctx, target); err != nil {
			r.config.logPrintf(ctx, slog.LevelWarn, "[HA] Native quorum acknowledgement: %v", err)
			ackErr = storage.AcceptedOutcome(storage.CommitApplied, "", err)
		}
	}
	ackDur := time.Since(ackStart)
	if traceWrites {
		r.config.logPrintf(context.Background(), slog.LevelInfo, "[HA Primary] Apply type=%d apply=%s ack=%s total=%s mode=%s wal=%d err=%v",
			cmd.Type, applyDur, ackDur, time.Since(start), r.config.HAStandby.SyncMode, publication.Position, ackErr)
	}
	return ackErr
}

func (r *HAStandbyReplicator) applyLocalCommand(ctx context.Context, cmd *Command, mode WALPublicationMode) (CommandPublication, error) {
	if r.native != nil {
		r.nativeCutMu.Lock()
		r.nativeApplies++
		r.nativeApplyEpoch++
		r.nativeCutMu.Unlock()
		defer func() {
			r.nativeCutMu.Lock()
			r.nativeApplies--
			r.nativeCutMu.Unlock()
		}()
	}
	return r.storage.ApplyCommand(ctx, cmd, mode)
}

// ApplyBatch applies multiple commands.
func (r *HAStandbyReplicator) ApplyBatch(ctx context.Context, cmds []*Command, timeout time.Duration) error {
	for _, cmd := range cmds {
		if err := r.Apply(ctx, cmd, timeout); err != nil {
			return err
		}
	}
	return nil
}

// waitForReplicationAck waits until the standby acknowledges the WAL position of
// this command's own published record. ctx carries the single publication+ACK
// budget constructed by Apply; this waiter never creates another timeout.
func (r *HAStandbyReplicator) waitForReplicationAck(ctx context.Context, target uint64) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if r.walStreamer.LastAcked() >= target {
			return nil
		}

		// Proactively attempt to send any pending WAL to reduce wait time.
		r.streamPendingWAL(ctx)

		select {
		case <-ctx.Done():
			return localizedError(localization.ReplicationHAAckTimedOut(string(r.config.HAStandby.SyncMode), target, ctx.Err()), ctx.Err())
		case <-ticker.C:
		}
	}
}

// quorumWaitTimeout resolves the one wait budget a quorum write spends on its own
// publication and on the standby ACK. Existing defaults are unchanged.
func (r *HAStandbyReplicator) quorumWaitTimeout(timeout time.Duration) time.Duration {
	if timeout > 0 {
		return timeout
	}
	// Use a conservative bound: 2x heartbeat interval or 500ms minimum.
	resolved := r.config.HAStandby.HeartbeatInterval * 2
	if resolved == 0 {
		return 500 * time.Millisecond
	}
	if resolved < 250*time.Millisecond {
		return 250 * time.Millisecond
	}
	return resolved
}

// IsLeader returns true if this is the primary.
func (r *HAStandbyReplicator) IsLeader() bool {
	return r.isPrimary.Load()
}

// LeaderAddr returns the primary address.
func (r *HAStandbyReplicator) LeaderAddr() string {
	if r.isPrimary.Load() {
		return r.config.AdvertiseAddr
	}
	return r.config.HAStandby.PeerAddr
}

// LeaderID returns the primary's node ID.
func (r *HAStandbyReplicator) LeaderID() string {
	if r.isPrimary.Load() {
		return r.config.NodeID
	}
	return "" // Unknown until we receive heartbeat
}

// Health returns health status.
func (r *HAStandbyReplicator) Health() *HealthStatus {
	r.mu.RLock()
	role, lastContact, standby := r.role, r.lastPrimaryHB, r.standbyConn
	received, receivedIdentity, ready := r.nativeReceived, r.nativeIdentity, r.nativeReady
	r.mu.RUnlock()

	state := "initializing"
	if r.started.Load() {
		state = "ready"
	}
	if r.work.Closing() {
		state = "closed"
	}

	if r.isPromoted.Load() && role == "standby" {
		role = "primary (promoted)"
	}

	var nativeProgress *HANativeProgress
	if r.native != nil && role == "primary" && state == "ready" {
		engine := r.native.engine
		nativeProgress = &HANativeProgress{LocalTarget: engine.ReplicationJournalTarget()}
		if ready && receivedIdentity == engine.ReplicationJournalIdentity() {
			nativeProgress.StandbyDurable = received
			nativeProgress.Ready = true
		}
	}
	return &HealthStatus{
		NativeRecovery: nativeProgress,
		Mode:           ModeHAStandby,
		AckMode:        r.config.HAStandby.SyncMode,
		NodeID:         r.config.NodeID,
		Role:           role,
		IsLeader:       r.isPrimary.Load(),
		State:          state,
		Healthy:        r.started.Load() && !r.work.Closing(),
		LastContact:    lastContact,
		Peers: []PeerStatus{
			{
				ID:          "peer",
				Address:     r.config.HAStandby.PeerAddr,
				Healthy:     standby != nil && standby.IsConnected() || r.primaryHealthy.Load(),
				LastContact: lastContact,
			},
		},
	}
}

// WaitForLeader blocks until primary is available.
func (r *HAStandbyReplicator) WaitForLeader(ctx context.Context) error {
	if r.isPrimary.Load() {
		return nil
	}

	// For standby, wait until we're connected to primary
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if r.primaryHealthy.Load() || r.isPrimary.Load() {
				return nil
			}
		}
	}
}

// Shutdown stops the replicator.
func (r *HAStandbyReplicator) Shutdown() error {
	r.work.BeginStop(r.retire)
	return r.work.JoinStopped()
}

// retire runs once, after every accepted unit of work has returned: it closes
// the connections and transport the loops used.
func (r *HAStandbyReplicator) retire() error {
	r.mu.Lock()
	standby, primary := r.standbyConn, r.primaryConn
	transport := r.transport
	r.mu.Unlock()

	var closeErr error
	if standby != nil {
		if err := standby.Close(); err != nil {
			closeErr = compose.Outcomes(closeErr, fmt.Errorf("HA standby connection close: %w", err))
		}
	}
	if primary != nil {
		if err := primary.Close(); err != nil {
			closeErr = compose.Outcomes(closeErr, fmt.Errorf("HA primary connection close: %w", err))
		}
	}
	if transport != nil {
		if err := transport.Close(); err != nil {
			closeErr = compose.Outcomes(closeErr, fmt.Errorf("HA transport close: %w", err))
		}
	}
	if r.native != nil {
		r.native.engine.SetSchemaReplication(nil)
		closeErr = errors.Join(closeErr, r.native.close())
	}
	return closeErr
}

// enter admits one unit of accepted work. It is refused once shutdown has
// sealed admission; the release is called on the work's actual return.
func (r *HAStandbyReplicator) enter() (func(), bool) {
	_, release, accepted := r.work.Acquire(r.work.Context())
	return release, accepted
}

// goWork launches fn as accepted work: enrolled before the goroutine exists,
// released when fn actually returns. It reports false once admission is sealed.
func (r *HAStandbyReplicator) goWork(fn func()) bool {
	release, accepted := r.enter()
	if !accepted {
		return false
	}
	go func() {
		defer release()
		fn()
	}()
	return true
}

// Mode returns the replication mode.
func (r *HAStandbyReplicator) Mode() ReplicationMode {
	return ModeHAStandby
}

// NodeID returns this node's ID.
func (r *HAStandbyReplicator) NodeID() string {
	return r.config.NodeID
}

// HandleWALBatch handles incoming WAL batch (for standby).
func (r *HAStandbyReplicator) HandleWALBatch(entries []*WALEntry) (*WALBatchResponse, error) {
	if r.native != nil {
		r.promoteMu.Lock()
		defer r.promoteMu.Unlock()
		if r.promoting != nil {
			return nil, ErrNotReady
		}
	}

	if r.currentRole() == "fenced" {
		return &WALBatchResponse{}, nil
	}
	if r.isPrimary.Load() {
		return nil, localizedError(localization.ReplicationHAPrimaryCannotReceiveWAL(), nil)
	}

	r.mu.Lock()
	r.lastPrimaryHB = time.Now()
	r.primaryHealthy.Store(true)
	r.mu.Unlock()

	requireDurable := len(entries) > 0 && entries[0] != nil && entries[0].RequireDurable
	lastApplied, err := r.walApplier.applyBatch(r.work.Context(), entries, requireDurable)
	if err != nil {
		return nil, err
	}

	return &WALBatchResponse{
		AckedPosition:    lastApplied,
		ReceivedPosition: lastApplied,
		Durable:          requireDurable,
	}, nil
}

// HandleHeartbeat handles incoming heartbeat (for standby).
func (r *HAStandbyReplicator) HandleHeartbeat(req *HeartbeatRequest) (*HeartbeatResponse, error) {
	contact := time.Now()
	r.mu.Lock()
	r.lastPrimaryHB = contact
	r.primaryHealthy.Store(true)
	reseed := r.standbyReseed
	r.mu.Unlock()

	walPos, err := r.storage.GetWALPosition()
	if err != nil {
		return nil, err
	}
	lag := boundedWALLag(req.WALPosition, walPos)
	if r.config.HAStandby.PeerAddr != "" {
		// The configured address is stable and bounded; request NodeID is
		// remote supplied and must not become a Prometheus label.
		r.metrics.get().observePeerLag(r.config.HAStandby.PeerAddr, -1, lag, contact)
	}

	return &HeartbeatResponse{
		NativeStaging: r.native != nil,
		NativeReseed:  reseed,
		NodeID:        r.config.NodeID,
		Role:          r.currentRole(),
		WALPosition:   walPos,
		Lag:           lag,
	}, nil
}

// HandleFence records a local stop decision. Independent fencing is still
// required to prove that the machine has lost its write authority.
func (r *HAStandbyReplicator) HandleFence(req *FenceRequest) (*FenceResponse, error) {
	release, ok := r.enter()
	if !ok {
		return nil, ErrClosed
	}
	defer release()

	if r.config.HAStandby.RoleStateDir != "" &&
		r.config.ReplicationSecret == "" && !(r.config.TLS.Enabled && r.config.TLS.VerifyClient) {
		return nil, fmt.Errorf("HA primary fencing: persistent fencing requires authenticated peer transport")
	}
	r.promoteMu.Lock()
	defer r.promoteMu.Unlock()
	if r.promoting != nil {
		return nil, fmt.Errorf("HA primary fencing: promotion in progress")
	}
	r.config.logPrintf(context.Background(), slog.LevelWarn, "[HA Primary] Received fence request: %s", req.Reason)

	r.mu.Lock()
	r.role = "fenced"
	r.isPrimary.Store(false)
	r.mu.Unlock()
	if err := persistLocalHARole(r.config, "fenced"); err != nil {
		return nil, err
	}
	return &FenceResponse{Fenced: true}, nil
}

// HandlePromote handles an incoming promote request from the peer.
// Today this is used as a lightweight coordination hook; the actual promotion
// decision remains local (based on health/auto-failover config).
func (r *HAStandbyReplicator) HandlePromote(req *PromoteRequest) (*PromoteResponse, error) {
	_ = req
	return &PromoteResponse{Ready: r.verifyPromotion(r.work.Context()) == nil}, nil
}

// Ensure HAStandbyReplicator implements Replicator.
var _ Replicator = (*HAStandbyReplicator)(nil)

// WALStreamer manages WAL streaming from primary.
type WALStreamer struct {
	storage      Storage
	batchSize    int
	lastAckedPos uint64
	ackedBytes   uint64
	bytesKnown   bool
	mu           sync.Mutex
}

// NewWALStreamer creates a new WAL streamer.
func NewWALStreamer(storage Storage, batchSize int) *WALStreamer {
	return &WALStreamer{
		storage:    storage,
		batchSize:  batchSize,
		bytesKnown: true,
	}
}

// GetPendingEntries returns WAL entries that haven't been acknowledged.
func (w *WALStreamer) GetPendingEntries(maxEntries int) ([]*WALEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.storage.GetWALEntries(w.lastAckedPos, maxEntries)
}

// AcknowledgePosition marks entries up to this position as acknowledged.
func (w *WALStreamer) AcknowledgePosition(pos uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if pos > w.lastAckedPos {
		// A caller without the acknowledged entries cannot account for their
		// payload bytes. Suppress that metric until a new streamer is built.
		w.bytesKnown = false
	}
	w.acknowledgePositionLocked(pos)
}

// AcknowledgeBatch advances the peer cursor and accounts only for entries
// acknowledged from this send. Concurrent sends can overlap; the previous
// cursor prevents counting their shared prefix twice.
func (w *WALStreamer) AcknowledgeBatch(entries []*WALEntry, pos uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if pos > w.lastAckedPos {
		for _, entry := range entries {
			if entry != nil && entry.Position > w.lastAckedPos && entry.Position <= pos && entry.Command != nil {
				w.ackedBytes += uint64(len(entry.Command.Data))
			}
		}
	}
	w.acknowledgePositionLocked(pos)
}

func (w *WALStreamer) acknowledgePositionLocked(pos uint64) {
	if pos > w.lastAckedPos {
		w.lastAckedPos = pos
	}

	// Allow storage to discard already-acknowledged in-memory WAL entries.
	if pruner, ok := w.storage.(interface{ PruneWALEntries(uptoPosition uint64) }); ok {
		pruner.PruneWALEntries(pos)
	}
}

// LagBytes returns unacknowledged command-payload bytes when the storage
// exposes its cumulative byte count and every ack was accompanied by its
// entries. A false result is unknown, not an observed zero.
func (w *WALStreamer) LagBytes() (int64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	provider, ok := w.storage.(interface{ TotalWALPayloadBytes() uint64 })
	if !ok || !w.bytesKnown {
		return 0, false
	}
	return boundedWALLag(provider.TotalWALPayloadBytes(), w.ackedBytes), true
}

// LastAcked returns the last acknowledged WAL position.
func (w *WALStreamer) LastAcked() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastAckedPos
}

// WALApplier applies WAL entries to storage.
type WALApplier struct {
	storage      Storage
	lastApplied  uint64
	lastDurable  uint64
	seeded       bool
	pendingBatch []*WALEntry
	mu           sync.Mutex
}

// NewWALApplier creates a new WAL applier.
func NewWALApplier(storage Storage) *WALApplier {
	return &WALApplier{storage: storage}
}

// ApplyBatch applies a batch of WAL entries; ctx is the caller's work context.
func (a *WALApplier) ApplyBatch(ctx context.Context, entries []*WALEntry) (uint64, error) {
	return a.applyBatch(ctx, entries, false)
}

type standbyBatchSyncer interface {
	syncStandbyBatch(context.Context) error
}

func (a *WALApplier) applyBatch(ctx context.Context, entries []*WALEntry, durable bool) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	var position uint64
	for _, entry := range entries {
		if entry == nil || entry.Command == nil || entry.Position <= position || entry.RequireDurable != durable {
			return 0, fmt.Errorf("replication: invalid or unordered HA WAL batch")
		}
		position = entry.Position
	}
	syncer, canSync := a.storage.(standbyBatchSyncer)
	if durable && !canSync {
		return 0, fmt.Errorf("replication: standby does not support durable acknowledgements")
	}
	var applied uint64
	for _, entry := range entries {
		if entry.Position <= a.lastApplied {
			continue
		}
		// Accepted apply completes even if the transport caller goes away.
		if _, err := a.storage.ApplyCommand(context.Background(), entry.Command, WALQueued); err != nil {
			return applied, err
		}
		a.lastApplied = entry.Position
		applied = entry.Position
	}
	if !durable {
		if applied == 0 && a.seeded && position <= a.lastApplied {
			// An authenticated sender can start by resending the prefix
			// already materialized by this standby's certified seed.
			return position, nil
		}
		return applied, nil
	}
	if position > a.lastDurable {
		if err := syncer.syncStandbyBatch(ctx); err != nil {
			// Keep the applied cursor so a resend can retry the sync without
			// applying an already-applied command again.
			return 0, err
		}
		a.lastDurable = a.lastApplied
	}
	return position, nil
}

// Flush ensures all pending entries are applied; ctx is the caller's work
// context.
func (a *WALApplier) Flush(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	for _, entry := range a.pendingBatch {
		// Same accepted apply contract as ApplyBatch: unbounded, nonwaiting.
		if _, err := a.storage.ApplyCommand(context.Background(), entry.Command, WALQueued); err != nil {
			return err
		}
	}

	a.pendingBatch = nil
	return nil
}

// NewDefaultTransport creates a ClusterTransport from a transport config.
// See transport.go for the full implementation.
//
// Deprecated: it applies only what config carries, not the replication
// secret or TLS settings of a replication Config. Build a node's transport
// with NewDefaultTransportFromConfig.
func NewDefaultTransport(config *ClusterTransportConfig) Transport {
	return NewClusterTransport(config)
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
