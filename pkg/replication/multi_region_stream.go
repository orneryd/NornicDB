package replication

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

func (r *MultiRegionReplicator) runCrossRegionReplication(ctx context.Context) {
	interval := r.config.MultiRegion.CrossRegionBatchTimeout
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.work.Context().Done():
			return
		case <-ticker.C:
			if r.localRaft.IsLeader() {
				r.connectToRemoteRegions(ctx)
				r.streamWALToRemoteRegions(ctx)
			}
		}
	}
}

func (r *MultiRegionReplicator) connectToRemoteRegions(ctx context.Context) {
	r.mu.RLock()
	transport := r.transport
	r.mu.RUnlock()
	if transport == nil {
		return
	}
	for _, target := range r.config.MultiRegion.RemoteRegions {
		r.mu.RLock()
		current := r.remoteConns[target.RegionID]
		next := r.remoteDialNext[target.RegionID]
		r.mu.RUnlock()
		if current != nil && current.IsConnected() {
			continue
		}
		for i := range target.Addrs {
			index := (next + i) % len(target.Addrs)
			addr := target.Addrs[index]
			conn, err := transport.Connect(ctx, addr)
			if err != nil {
				r.config.logPrintf(ctx, slog.LevelWarn, "[MultiRegion %s] Connect to region %s at %s: %v",
					r.config.NodeID, target.RegionID, addr, err)
				continue
			}
			r.mu.Lock()
			r.remoteConns[target.RegionID] = conn
			if r.remoteDialNext == nil {
				r.remoteDialNext = make(map[string]int)
			}
			r.remoteDialNext[target.RegionID] = (index + 1) % len(target.Addrs)
			r.mu.Unlock()
			break
		}
	}
}

// regionalWindow copies only locally applied entries. The projection WAL is
// admitted before native application, so its position is not a commit frontier.
func (r *RaftReplicator) regionalWindow(after uint64, limit int) ([]*WALEntry, uint64) {
	r.logMu.RLock()
	defer r.logMu.RUnlock()

	scanned := after
	var entries []*WALEntry
	for i := after + 1; i <= r.lastApplied && i < uint64(len(r.log)) && i-after <= uint64(limit); i++ {
		entry := r.log[i]
		scanned = i
		if entry.Command == nil || entry.RegionalReplay {
			continue
		}
		entries = append(entries, &WALEntry{Position: entry.Index, Timestamp: entry.Command.Timestamp.UnixNano(), Command: entry.Command})
	}
	return entries, scanned
}

func (r *MultiRegionReplicator) streamWALToRemoteRegions(ctx context.Context) {
	r.mu.RLock()
	conns := make(map[string]PeerConnection, len(r.remoteConns))
	for id, conn := range r.remoteConns {
		conns[id] = conn
	}
	r.mu.RUnlock()
	limit := r.config.MultiRegion.CrossRegionBatchSize
	if limit <= 0 {
		limit = 100
	}
	var sends sync.WaitGroup
	for region, conn := range conns {
		if !r.localRaft.IsLeader() || !conn.IsConnected() {
			continue
		}
		sends.Go(func() { r.sendRegionalWindow(ctx, region, conn, limit) })
	}
	sends.Wait()
}

func (r *MultiRegionReplicator) sendRegionalWindow(ctx context.Context, region string, conn PeerConnection, limit int) {
	r.mu.RLock()
	after := r.remoteAck[region]
	r.mu.RUnlock()
	entries, scanned := r.localRaft.regionalWindow(after, limit)
	if len(entries) > 0 {
		send, cancel := context.WithTimeout(ctx, 30*time.Second)
		response, err := conn.SendWALBatch(send, entries)
		cancel()
		if err != nil || response == nil || response.AckedPosition != entries[len(entries)-1].Position {
			r.config.logPrintf(ctx, slog.LevelWarn, "[MultiRegion %s] Region %s did not acknowledge its WAL window: %v",
				r.config.NodeID, region, err)
			// Connect can choose the next configured address on the next tick.
			// The transport retains connection ownership.
			r.mu.Lock()
			delete(r.remoteConns, region)
			r.mu.Unlock()
			return
		}
	}
	r.mu.Lock()
	if r.remoteAck == nil {
		r.remoteAck = make(map[string]uint64)
	}
	r.remoteAck[region] = scanned
	r.mu.Unlock()
}

// HandleWALBatch submits remote graph transactions to the destination region's
// local Raft leader. Native logical transaction receipts make a resent prefix
// safe. The log marks accepted imports so a response cannot feed an echo back
// into the source stream.
func (r *MultiRegionReplicator) HandleWALBatch(entries []*WALEntry) (*WALBatchResponse, error) {
	release, ok := r.enter()
	if !ok {
		return nil, ErrClosed
	}
	defer release()
	if err := checkApplyReadiness(r.work.Closing(), r.started.Load()); err != nil {
		return nil, err
	}
	if !r.localRaft.IsLeader() {
		// An empty acknowledgement lets the sender try another configured
		// coordinator immediately. A handler error has no WAL reply frame
		// and would leave the remote sender waiting for its RPC deadline.
		return &WALBatchResponse{}, nil
	}

	var position uint64
	for _, entry := range entries {
		if entry == nil || entry.Position <= position || entry.Command == nil || entry.Command.Type != CmdCommitTransaction {
			return nil, fmt.Errorf("multi-region: incoming WAL must contain ordered, accepted entity transactions")
		}
		if _, _, err := storage.DecodeEntityTransaction(entry.Command.Data); err != nil {
			return nil, fmt.Errorf("multi-region: invalid accepted transaction: %w", err)
		}
		position = entry.Position
	}
	for _, entry := range entries {
		cmd := *entry.Command
		cmd.accepted = nil
		ctx := r.work.Context()
		if err := checkCommandCapacity(ctx, r.storage, &cmd); err != nil {
			return nil, err
		}
		future := &applyFuture{cmd: &cmd, errCh: make(chan error, 1), regionalReplay: true}
		if err := r.localRaft.processApply(ctx, future, raftApplyQueue{timeout: 30 * time.Second}); err != nil {
			return nil, err
		}
	}
	return &WALBatchResponse{AckedPosition: position, ReceivedPosition: position}, nil
}
