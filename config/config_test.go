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
		{"tls missing CA", func(c *NodeConfig) { c.RaftAddress, c.TLS = ":2", &TLSConfig{CertFile: "c", KeyFile: "k"} }, "ca_file"},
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
