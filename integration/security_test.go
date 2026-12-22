package integration_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/config"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// writeTestPKI writes a CA and one certificate for 127.0.0.1 signed by it,
// returning the paths and the CA pool.
func writeTestPKI(t *testing.T) (*config.TLSConfig, *x509.CertPool) {
	t.Helper()
	directory := t.TempDir()
	newKey := func() *ecdsa.PrivateKey {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	write := func(name, kind string, der []byte) string {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	caKey := newKey()
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "arbiterdb test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	nodeKey := newKey()
	nodeDER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "arbiterdb node"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, caCert, &nodeKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(nodeKey)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return &config.TLSConfig{
		CertFile: write("node.pem", "CERTIFICATE", nodeDER),
		KeyFile:  write("node-key.pem", "EC PRIVATE KEY", keyDER),
		CAFile:   write("ca.pem", "CERTIFICATE", caDER),
	}, pool
}

// A cluster with split listeners elects over mutual TLS, keeps redirecting
// clients to client addresses, rejects admin calls without the token, and
// rejects Raft calls from a peer without a CA-signed certificate (#23).
func TestRealClusterSplitsListenersAndAuthenticates(t *testing.T) {
	const token = "s3cret-admin-token"
	pki, pool := writeTestPKI(t)
	raftAddresses, adminAddresses := map[string]string{}, map[string]string{}
	for _, id := range []string{"node1", "node2", "node3"} {
		raftAddresses[id], adminAddresses[id] = freeAddress(t), freeAddress(t)
	}
	cluster := newCustomProcessCluster(t, 0, nil, func(cfg *config.NodeConfig) {
		cfg.RaftAddress, cfg.AdminAddress = raftAddresses[cfg.NodeID], adminAddresses[cfg.NodeID]
		cfg.TLS, cfg.AdminToken = pki, token
		for i := range cfg.Peers {
			cfg.Peers[i].RaftAddress = raftAddresses[cfg.Peers[i].ID]
			cfg.Peers[i].AdminAddress = adminAddresses[cfg.Peers[i].ID]
		}
	})
	cluster.startAll()
	leader := cluster.waitForLeader("")
	cluster.put("secure", "value") // starts at node1, so it may follow a client redirect
	if got := cluster.get("secure"); got != "value" {
		t.Fatalf("get = %q, want value", got)
	}

	follower := "node1"
	if leader == follower {
		follower = "node2"
	}
	if _, err := membersAt(t, adminAddresses[follower]); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("admin call without token: error = %v, want Unauthenticated", err)
	}
	if _, err := membersAt(t, cluster.addresses[follower]); status.Code(err) != codes.Unimplemented {
		t.Fatalf("admin call on the client port: error = %v, want Unimplemented", err)
	}

	// Starting at a follower's admin port, the not-leader hint must name the
	// leader's admin port for the retry to reach the admin service.
	admin, err := transport.NewClusterClient([]string{adminAddresses[follower]})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	if err := admin.RemoveMember(ctx, "nobody"); !errors.Is(err, raft.ErrMemberNotFound) && status.Code(err) != codes.NotFound {
		t.Fatalf("redirected admin call: error = %v, want NotFound from the leader", err)
	}

	appendEntries := func(credentials credentials.TransportCredentials) error {
		conn, err := grpc.NewClient(raftAddresses[leader], grpc.WithTransportCredentials(credentials))
		if err != nil {
			return err
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = api.NewRaftServiceClient(conn).AppendEntries(ctx, &api.AppendEntriesRequest{Term: 1 << 40, LeaderId: "intruder"})
		return err
	}
	if err := appendEntries(insecure.NewCredentials()); err == nil {
		t.Fatal("plaintext AppendEntries was accepted")
	}
	noClientCert := credentials.NewTLS(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13})
	if err := appendEntries(noClientCert); err == nil {
		t.Fatal("AppendEntries without a client certificate was accepted")
	}
	if got := cluster.waitForLeader(""); got != leader {
		t.Fatalf("leader changed from %s to %s after rejected intruder calls", leader, got)
	}
}

// With client_tls, KV and admin calls work over TLS on the client port and a
// plaintext client is refused (#40).
func TestRealClusterServesClientsOverTLS(t *testing.T) {
	const token = "s3cret-admin-token"
	pki, _ := writeTestPKI(t)
	raftAddresses := map[string]string{}
	for _, id := range []string{"node1", "node2", "node3"} {
		raftAddresses[id] = freeAddress(t)
	}
	cluster := newCustomProcessCluster(t, 0, nil, func(cfg *config.NodeConfig) {
		cfg.RaftAddress, cfg.AdminToken = raftAddresses[cfg.NodeID], token
		cfg.ClientTLS = &config.ClientTLSConfig{CertFile: pki.CertFile, KeyFile: pki.KeyFile}
		for i := range cfg.Peers {
			cfg.Peers[i].RaftAddress = raftAddresses[cfg.Peers[i].ID]
		}
	})
	clientCredentials, err := transport.ClientTLS(pki.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	cluster.dialOptions = []grpc.DialOption{grpc.WithTransportCredentials(clientCredentials)}
	cluster.startAll()
	cluster.waitForLeader("")
	cluster.put("over-tls", "value")
	if got := cluster.get("over-tls"); got != "value" {
		t.Fatalf("get = %q, want value", got)
	}

	admin, err := transport.NewClusterClient(cluster.addressList(), cluster.dialOptions...)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	members, err := admin.ListMembers(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token))
	if err != nil || len(members.GetMembers()) != 2 {
		t.Fatalf("admin call over TLS: members=%v error=%v", members, err)
	}

	plaintext, err := transport.NewGRPCClient(cluster.addresses["node1"])
	if err != nil {
		t.Fatal(err)
	}
	defer plaintext.Close()
	if _, err := plaintext.Status(ctx); status.Code(err) != codes.Unavailable {
		t.Fatalf("plaintext call to a TLS port: error = %v, want Unavailable", err)
	}
}
