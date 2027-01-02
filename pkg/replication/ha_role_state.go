package replication

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const haRoleFile = "ha-role.json"

type localHARole struct {
	Version   int                   `json:"version"`
	Node      string                `json:"node"`
	Peer      string                `json:"peer"`
	Role      string                `json:"role"`
	Promotion *nativePromotionProof `json:"native_promotion,omitempty"`
}

// ResolveLocalHARole checks the deployment identity against the persisted HA
// role in the local graph directory. An empty result means the store has no
// recorded role transition. Call this before opening even a standalone store
// so a changed cluster mode cannot bypass a fence. Embedders of the lower-level
// HA runtime specify the same directory with HAStandbyConfig.RoleStateDir.
// On a matching HA deployment, the recorded node ID replaces a fresh auto-
// generated default so the transport uses the same identity after restart.
func ResolveLocalHARole(dir string, config *Config) (string, error) {
	if dir == "" {
		return "", nil
	}
	data, err := os.ReadFile(filepath.Join(dir, haRoleFile))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("HA role state: %w", err)
	}
	var state localHARole
	if err := json.Unmarshal(data, &state); err != nil {
		return "", fmt.Errorf("HA role state: %w", err)
	}
	if state.Version != 1 || state.Node == "" || state.Peer == "" {
		return "", fmt.Errorf("HA role state: invalid recorded identity")
	}
	matches := config != nil && config.Mode == ModeHAStandby && config.HAStandby.PeerAddr == state.Peer
	if state.Role == "fenced" && (!matches || config.HAStandby.Role != "standby") {
		return "", fmt.Errorf("HA role state: node %q is durably fenced and requires verified rejoin", state.Node)
	}
	if !matches || (state.Role != "primary" && state.Role != "standby" && state.Role != "fenced") {
		return "", fmt.Errorf("HA role state: startup does not match the recorded primary and peer")
	}
	if config.NodeID != state.Node {
		if config.generatedNodeID == "" || config.NodeID != config.generatedNodeID {
			return "", fmt.Errorf("HA role state: startup does not match the recorded primary and peer")
		}
		config.NodeID = state.Node
	}
	return state.Role, nil
}

// persistLocalHARole atomically installs authority before reporting a successful
// role change. The marker belongs to the graph store even if the replication
// journal is mounted elsewhere.
func persistLocalHARole(config *Config, role string) error {
	return persistLocalHARoleWithProof(config, role, nil)
}

func persistLocalHARoleWithProof(config *Config, role string, proof *nativePromotionProof) error {
	dir := config.HAStandby.RoleStateDir
	if dir == "" {
		return nil
	}
	state := localHARole{Version: 1, Node: config.NodeID, Peer: config.HAStandby.PeerAddr, Role: role, Promotion: proof}
	if err := persistHAFile(dir, haRoleFile, state); err != nil {
		return fmt.Errorf("HA role state: %w", err)
	}
	return nil
}

func persistHAFile(dir, name string, state any) error {
	file, err := os.CreateTemp(dir, ".ha-state-*")
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}
	defer os.Remove(file.Name())
	writeErr := json.NewEncoder(file).Encode(state)
	err = errors.Join(writeErr, file.Sync(), file.Close())
	if err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if err := os.Rename(file.Name(), filepath.Join(dir, name)); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	if err := storage.SyncDir(dir); err != nil {
		return fmt.Errorf("sync directory: %w", err)
	}
	return nil
}
