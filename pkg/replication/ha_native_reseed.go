package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const haReseedFile = "ha-reseed.json"

type haReseedState struct {
	Peer            string
	Node            string
	Source          storage.ReplicationSource
	ProjectionEpoch string
	ProjectionFloor uint64
	NativeCut       uint64
	Installed       bool
}

func (r *HAStandbyReplicator) loadReseedFloor() error {
	if r.config.HAStandby.RoleStateDir == "" || !r.canReseed() {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(r.config.HAStandby.RoleStateDir, haReseedFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if r.native == nil {
		return fmt.Errorf("verified standby rejoin requires authenticated native replication")
	}
	var seed haReseedState
	if err := json.Unmarshal(raw, &seed); err != nil {
		return err
	}
	if seed.Peer != r.config.HAStandby.PeerAddr || seed.Node != r.config.NodeID || seed.ProjectionEpoch == "" {
		return fmt.Errorf("native standby seed belongs to a different deployment")
	}
	if seed.Installed {
		r.installReseedFloor(seed)
	} else {
		r.reseedNeedsRecovery = true
	}
	return nil
}

func (r *HAStandbyReplicator) installReseedFloor(seed haReseedState) {
	r.reseededProjection = &seed
	r.walApplier.mu.Lock()
	defer r.walApplier.mu.Unlock()
	r.walApplier.seeded = true
	r.walApplier.lastApplied = seed.ProjectionFloor
	r.walApplier.lastDurable = seed.ProjectionFloor
}

func (r *HAStandbyReplicator) canReseed() bool {
	role := r.currentRole()
	return role == "standby" || (role == "fenced" && r.config.HAStandby.Role == "standby")
}

// ReseedStandby requests a fresh native checkpoint from the authenticated
// primary and replaces the local standby graph with that checkpoint. Graph
// streaming resumes at its paired projection cursor, so previously projected
// commands cannot run on top of the authoritative checkpoint a second time.
func (r *HAStandbyReplicator) ReseedStandby(ctx context.Context) error {
	release, accepted := r.enter()
	if !accepted {
		return ErrClosed
	}
	defer release()
	if r.native == nil || r.config.HAStandby.ActivateCheckpoint == nil || !r.canReseed() {
		return fmt.Errorf("reseed requires a standby with native checkpoint activation")
	}
	request := uuid.NewString()
	r.mu.Lock()
	if r.standbyReseed != "" {
		r.mu.Unlock()
		return ErrNotReady
	}
	r.standbyReseed = request
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.standbyReseed = ""
		r.mu.Unlock()
	}()

	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		state, err := r.native.loadState()
		if err == nil && state.Reseed == request {
			return r.activateReseed(ctx, state)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.work.Context().Done():
			return ErrClosed
		case <-poll.C:
		}
	}
}

func (r *HAStandbyReplicator) activateReseed(ctx context.Context, state haNativeState) error {
	r.promoteMu.Lock()
	if !r.canReseed() || r.promoting != nil || r.reseeding {
		r.promoteMu.Unlock()
		return ErrNotReady
	}
	r.reseeding = true
	r.promoteMu.Unlock()
	defer func() {
		r.promoteMu.Lock()
		r.reseeding = false
		r.promoteMu.Unlock()
	}()
	// With reseeding set, only an already-admitted native write can
	// change the archive. Read its final state after it finishes.
	r.native.mu.Lock()
	current, err := r.native.loadState()
	r.native.mu.Unlock()
	if err != nil {
		return err
	}
	if current != state {
		return ErrNotReady
	}
	if state.Source.Standby != r.config.NodeID || state.ProjectionEpoch == "" {
		return fmt.Errorf("reseed checkpoint has no matching peer projection")
	}
	if err := requireSingleNativeHAStore(r.config.HAStandby.RoleStateDir); err != nil {
		return err
	}
	stage, err := storage.OpenReplicationStaging(filepath.Join(r.native.root, state.Stage), state.Source, r.native.key)
	if err != nil {
		return err
	}
	seed := haReseedState{
		Peer: r.config.HAStandby.PeerAddr, Node: r.config.NodeID, Source: state.Source,
		ProjectionEpoch: state.ProjectionEpoch, ProjectionFloor: state.ProjectionFloor,
	}
	r.promoteMu.Lock()
	r.reseedNeedsRecovery = true
	r.promoteMu.Unlock()
	if err := persistHAFile(r.config.HAStandby.RoleStateDir, haReseedFile, seed); err != nil {
		return err
	}
	cut, err := r.config.HAStandby.ActivateCheckpoint(ctx, stage, true)
	if err != nil {
		return err
	}
	if err := persistLocalHARole(r.config, "standby"); err != nil {
		return err
	}
	seed.NativeCut, seed.Installed = cut, true
	if err := persistHAFile(r.config.HAStandby.RoleStateDir, haReseedFile, seed); err != nil {
		return err
	}
	r.promoteMu.Lock()
	r.installReseedFloor(seed)
	r.reseedNeedsRecovery = false
	r.mu.Lock()
	r.role = "standby"
	r.mu.Unlock()
	r.promoteMu.Unlock()
	return nil
}
