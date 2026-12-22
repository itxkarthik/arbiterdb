package config

import (
	"strings"
	"testing"
)

func TestValidateListenersAndTLS(t *testing.T) {
	tlsFiles := &TLSConfig{CertFile: "c", KeyFile: "k", CAFile: "ca"}
	for _, test := range []struct {
		name string
		edit func(*NodeConfig)
		want string // empty: valid
	}{
		{"shared port", func(*NodeConfig) {}, ""},
		{"split ports with tls", func(c *NodeConfig) { c.RaftAddress, c.AdminAddress, c.TLS = ":2", ":3", tlsFiles }, ""},
		{"raft reuses client port", func(c *NodeConfig) { c.RaftAddress = c.Address }, "raft_address must differ from address"},
		{"admin reuses metrics port", func(c *NodeConfig) { c.MetricsAddress, c.AdminAddress = ":9", ":9" }, "metrics_address must differ from admin_address"},
		{"tls without raft port", func(c *NodeConfig) { c.TLS = tlsFiles }, "separate raft_address"},
		{"tls peer without raft port", func(c *NodeConfig) {
			c.RaftAddress, c.TLS, c.Peers = ":2", tlsFiles, []Peer{{ID: "node2", Address: ":4"}}
		}, `raft_address for peer "node2"`},
		{"address without port", func(c *NodeConfig) { c.Address = "localhost" }, `address "localhost" must be host:port`},
		{"metrics address with empty port", func(c *NodeConfig) { c.MetricsAddress = "localhost:" }, "metrics_address"},
		{"peer address without port", func(c *NodeConfig) { c.Peers = []Peer{{ID: "node2", Address: "node2"}} }, `peer "node2" address`},
		{"peer raft address without port", func(c *NodeConfig) { c.Peers = []Peer{{ID: "node2", Address: ":4", RaftAddress: "x"}} }, `peer "node2" raft_address`},
		{"peer reuses own address", func(c *NodeConfig) { c.Peers = []Peer{{ID: "node2", Address: ":1"}} }, `already used by "node1"`},
		{"two peers share an address", func(c *NodeConfig) {
			c.Peers = []Peer{{ID: "node2", Address: ":4"}, {ID: "node3", Address: ":4"}}
		}, `peer "node3" address :4 is already used by "node2"`},
		{"peers with distinct addresses", func(c *NodeConfig) {
			c.Peers = []Peer{{ID: "node2", Address: "h2:4"}, {ID: "node3", Address: "h3:4", Role: "learner"}}
		}, ""},
		{"missing node id", func(c *NodeConfig) { c.NodeID = " " }, "node_id is required"},
		{"missing data dir", func(c *NodeConfig) { c.DataDir = "" }, "data_dir is required"},
		{"bad role", func(c *NodeConfig) { c.Role = "witness" }, "role must be voter or learner"},
		{"node is its own peer", func(c *NodeConfig) { c.Peers = []Peer{{ID: "node1", Address: ":4"}} }, "its own peer"},
		{"duplicate peer id", func(c *NodeConfig) {
			c.Peers = []Peer{{ID: "node2", Address: ":4"}, {ID: "node2", Address: ":5"}}
		}, `duplicate peer id "node2"`},
		{"tls missing CA", func(c *NodeConfig) { c.RaftAddress, c.TLS = ":2", &TLSConfig{CertFile: "c", KeyFile: "k"} }, "ca_file"},
		{"client tls", func(c *NodeConfig) { c.RaftAddress, c.ClientTLS = ":2", &ClientTLSConfig{CertFile: "c", KeyFile: "k"} }, ""},
		{"client tls missing key", func(c *NodeConfig) { c.RaftAddress, c.ClientTLS = ":2", &ClientTLSConfig{CertFile: "c"} }, "key_file"},
		{"client tls without raft port", func(c *NodeConfig) { c.ClientTLS = &ClientTLSConfig{CertFile: "c", KeyFile: "k"} }, "client_tls requires a separate raft_address"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := NodeConfig{NodeID: "node1", Address: ":1", DataDir: "data"}
			test.edit(&cfg)
			err := cfg.Validate()
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("Validate() = %v, want %q", err, test.want)
			}
		})
	}
}
