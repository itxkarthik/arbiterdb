// Package config loads and validates node configuration files.
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
)

// Peer identifies a Raft peer. Address is its client address; RaftAddress
// and AdminAddress default to it when the peer serves everything on one port.
type Peer struct {
	ID           string `json:"id"`
	Address      string `json:"address"`
	RaftAddress  string `json:"raft_address,omitempty"`
	AdminAddress string `json:"admin_address,omitempty"`
	Role         string `json:"role,omitempty"`
}

// TLSConfig holds PEM files for mutual TLS between peers on the Raft port.
type TLSConfig struct {
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
	CAFile   string `json:"ca_file"`
}

// ClientTLSConfig holds the PEM certificate and key that the client and admin
// listeners present. Clients need no certificate of their own.
type ClientTLSConfig struct {
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
}

// NodeConfig contains the runtime configuration for one ArbiterDB node.
type NodeConfig struct {
	NodeID         string `json:"node_id"`
	Role           string `json:"role,omitempty"`
	Address        string `json:"address"`
	MetricsAddress string `json:"metrics_address,omitempty"`
	// RaftAddress and AdminAddress move those services off Address.
	RaftAddress  string     `json:"raft_address,omitempty"`
	AdminAddress string     `json:"admin_address,omitempty"`
	TLS          *TLSConfig `json:"tls,omitempty"`
	// ClientTLS serves the client and admin ports over TLS.
	ClientTLS *ClientTLSConfig `json:"client_tls,omitempty"`
	// AdminToken, when set, is required as "authorization: Bearer <token>"
	// on every admin RPC.
	AdminToken        string `json:"admin_token,omitempty"`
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
	if err := c.validateListeners(); err != nil {
		return err
	}
	if err := c.validateTLS(); err != nil {
		return err
	}
	return c.validatePeers()
}

// validateListeners checks that each listener is host:port and unique.
func (c NodeConfig) validateListeners() error {
	listeners := map[string]string{}
	for _, listener := range [][2]string{{"address", c.Address}, {"raft_address", c.RaftAddress}, {"admin_address", c.AdminAddress}, {"metrics_address", c.MetricsAddress}} {
		if listener[1] == "" {
			continue
		}
		if err := checkHostPort(listener[0], listener[1]); err != nil {
			return err
		}
		if other, taken := listeners[listener[1]]; taken {
			return fmt.Errorf("%s must differ from %s", listener[0], other)
		}
		listeners[listener[1]] = listener[0]
	}
	return nil
}

func (c NodeConfig) validateTLS() error {
	if c.TLS != nil && (c.TLS.CertFile == "" || c.TLS.KeyFile == "" || c.TLS.CAFile == "") {
		return fmt.Errorf("tls needs cert_file, key_file and ca_file")
	}
	if c.ClientTLS != nil && (c.ClientTLS.CertFile == "" || c.ClientTLS.KeyFile == "") {
		return fmt.Errorf("client_tls needs cert_file and key_file")
	}
	// Peer TLS demands client certificates, which KV clients do not have, and
	// client TLS would make peers dial Raft through a TLS client port.
	for _, field := range []string{"tls", "client_tls"} {
		if (field == "tls" && c.TLS == nil) || (field == "client_tls" && c.ClientTLS == nil) {
			continue
		}
		if c.RaftAddress == "" {
			return fmt.Errorf("%s requires a separate raft_address", field)
		}
		for _, peer := range c.Peers {
			if peer.RaftAddress == "" {
				return fmt.Errorf("%s requires raft_address for peer %q", field, peer.ID)
			}
		}
	}
	return nil
}

// validatePeers checks each peer and that no two members share an address.
func (c NodeConfig) validatePeers() error {
	peerIDs := make(map[string]struct{}, len(c.Peers))
	peerAddresses := map[string]string{c.Address: c.NodeID}
	for _, peer := range c.Peers {
		if strings.TrimSpace(peer.ID) == "" {
			return fmt.Errorf("peer id is required")
		}
		if strings.TrimSpace(peer.Address) == "" {
			return fmt.Errorf("peer %q address is required", peer.ID)
		}
		for _, address := range [][2]string{{"address", peer.Address}, {"raft_address", peer.RaftAddress}, {"admin_address", peer.AdminAddress}} {
			if address[1] == "" {
				continue
			}
			if err := checkHostPort(fmt.Sprintf("peer %q %s", peer.ID, address[0]), address[1]); err != nil {
				return err
			}
		}
		if owner, taken := peerAddresses[peer.Address]; taken {
			return fmt.Errorf("peer %q address %s is already used by %q", peer.ID, peer.Address, owner)
		}
		peerAddresses[peer.Address] = peer.ID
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

// checkHostPort rejects an address that net.Listen or grpc.Dial cannot use.
func checkHostPort(field, address string) error {
	if _, port, err := net.SplitHostPort(address); err != nil || port == "" {
		return fmt.Errorf("%s %q must be host:port", field, address)
	}
	return nil
}
