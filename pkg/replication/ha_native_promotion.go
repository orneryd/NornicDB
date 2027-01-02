package replication

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// HAFenceConfirmation identifies an independent power-off that the operator
// has verified in the infrastructure console. The caller must authenticate
// the operator and record the confirmation before invoking promotion.
type HAFenceConfirmation struct {
	Peer      string `json:"peer"`
	Resource  string `json:"resource"`
	Reference string `json:"reference"`
	Operator  string `json:"operator"`
}

type nativePromotionProof struct {
	Source   storage.ReplicationSource `json:"source"`
	Sequence uint64                    `json:"sequence"`
	Fence    HAFenceConfirmation       `json:"fence"`
}

// PromoteFenced installs the standby's locally verified checkpoint and its
// durable journal before granting the primary role. The caller attests that
// the configured old primary remains independently fenced. A recent live
// heartbeat disqualifies the confirmation.
func (r *HAStandbyReplicator) PromoteFenced(ctx context.Context, fence HAFenceConfirmation) error {
	release, accepted := r.enter()
	if !accepted {
		return ErrClosed
	}
	defer release()
	if r.native == nil || r.config.HAStandby.ActivateCheckpoint == nil || r.currentRole() != "standby" {
		return fmt.Errorf("native promotion requires a standby with checkpoint activation")
	}
	if fence.Peer != r.config.HAStandby.PeerAddr || fence.Resource == "" || fence.Reference == "" || fence.Operator == "" {
		return fmt.Errorf("native promotion requires confirmation of the configured peer's independent fence")
	}
	return r.promoteTransition(ctx, func(ctx context.Context) (*nativePromotionProof, error) {
		r.mu.RLock()
		last := r.lastPrimaryHB
		r.mu.RUnlock()
		if !last.IsZero() && time.Since(last) <= r.config.HAStandby.FailoverTimeout {
			return nil, fmt.Errorf("native promotion requires an expired primary heartbeat")
		}
		if err := requireSingleNativeHAStore(filepath.Dir(r.native.root)); err != nil {
			return nil, err
		}
		// Promotion admission blocks new native writes. Wait for a write
		// admitted before promotion to finish before reading the cut.
		r.native.mu.Lock()
		state, err := r.native.loadState()
		r.native.mu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("open native promotion state: %w", err)
		}
		if state.Source.Standby != r.config.NodeID {
			return nil, fmt.Errorf("native checkpoint belongs to a different standby")
		}
		stage, err := storage.OpenReplicationStaging(filepath.Join(r.native.root, state.Stage), state.Source, r.native.key)
		if err != nil {
			return nil, err
		}
		sequence, err := r.config.HAStandby.ActivateCheckpoint(ctx, stage, false)
		if err != nil {
			return nil, err
		}
		if sequence != stage.ReceivedCursor() {
			return nil, fmt.Errorf("native promotion activated %d, expected durable cut %d", sequence, stage.ReceivedCursor())
		}
		return &nativePromotionProof{Source: state.Source, Sequence: sequence, Fence: fence}, nil
	})
}

func requireSingleNativeHAStore(root string) error {
	entries, err := os.ReadDir(storage.PreparedDatabasesDirectory(root))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("native HA checkpoint requires all databases in the root store")
	}
	return nil
}
