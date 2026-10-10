// Package config loads and validates node configuration files.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// Peer identifies a Raft peer and the address at which it accepts RPCs.
type Peer struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Role    string `json:"role,omitempty"`
}

// NodeConfig contains the runtime configuration for one ArbiterDB node.
type NodeConfig struct {
	NodeID            string `json:"node_id"`
	Role              string `json:"role,omitempty"`
	Address           string `json:"address"`
	MetricsAddress    string `json:"metrics_address,omitempty"`
	Peers             []Peer `json:"peers"`
	DataDir           string `json:"data_dir"`
	SnapshotThreshold uint64 `json:"snapshot_threshold"`
}

// Load reads, decodes, and validates a node configuration file.
func Load(path string) (*NodeConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	var config NodeConfig
	if err := json.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("decode config %q: %w", path, err)
	}

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("validate config %q: %w", path, err)
	}

	return &config, nil
}

// Validate verifies that the configuration has the fields needed to start a node.
func (c NodeConfig) Validate() error {
	if strings.TrimSpace(c.NodeID) == "" {
		return fmt.Errorf("node_id is required")
	}
	if c.Role != "" && c.Role != "voter" && c.Role != "learner" {
		return fmt.Errorf("role must be voter or learner")
	}
	if strings.TrimSpace(c.Address) == "" {
		return fmt.Errorf("address is required")
	}
	if strings.TrimSpace(c.DataDir) == "" {
		return fmt.Errorf("data_dir is required")
	}
	if c.MetricsAddress != "" && c.MetricsAddress == c.Address {
		return fmt.Errorf("metrics_address must differ from address")
	}

	peerIDs := make(map[string]struct{}, len(c.Peers))
	for _, peer := range c.Peers {
		if strings.TrimSpace(peer.ID) == "" {
			return fmt.Errorf("peer id is required")
		}
		if strings.TrimSpace(peer.Address) == "" {
			return fmt.Errorf("peer %q address is required", peer.ID)
		}
		if peer.Role != "" && peer.Role != "voter" && peer.Role != "learner" {
			return fmt.Errorf("peer %q role must be voter or learner", peer.ID)
		}
		if peer.ID == c.NodeID {
			return fmt.Errorf("node %q cannot be its own peer", c.NodeID)
		}
		if _, exists := peerIDs[peer.ID]; exists {
			return fmt.Errorf("duplicate peer id %q", peer.ID)
		}
		peerIDs[peer.ID] = struct{}{}
	}

	return nil
}
