package transport

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// AdminTokenInterceptor rejects AdminService calls that do not carry
// "authorization: Bearer <token>". Other services pass through, so it works
// whether admin shares a server or has its own. An empty token disables it.
func AdminTokenInterceptor(token string) grpc.UnaryServerInterceptor {
	want := []byte("Bearer " + token)
	prefix := "/" + api.AdminService_ServiceDesc.ServiceName + "/"
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if token != "" && strings.HasPrefix(info.FullMethod, prefix) {
			md, _ := metadata.FromIncomingContext(ctx)
			values := md.Get("authorization")
			if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), want) != 1 {
				return nil, status.Error(codes.Unauthenticated, "admin token required")
			}
		}
		return handler(ctx, req)
	}
}

// PeerTLS loads mutual TLS 1.3 for the Raft port: the server accepts only
// clients with a certificate signed by the CA, and the client verifies the
// server against the same CA.
func PeerTLS(certFile, keyFile, caFile string) (server, client credentials.TransportCredentials, err error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("load peer certificate: %w", err)
	}
	pool, err := loadCAPool(caFile)
	if err != nil {
		return nil, nil, err
	}
	server = credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{certificate},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	})
	client = credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{certificate},
		RootCAs:      pool,
		MinVersion:   tls.VersionTLS13,
	})
	return server, client, nil
}

// ServerTLS loads TLS 1.3 for the client and admin ports. Clients are not
// asked for a certificate, so they only need the CA to verify the server.
func ServerTLS(certFile, keyFile string) (credentials.TransportCredentials, error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load client TLS certificate: %w", err)
	}
	return credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13}), nil
}

// ClientTLS dials the client and admin ports over TLS 1.3, trusting only
// servers whose certificate the CA in caFile signed.
func ClientTLS(caFile string) (credentials.TransportCredentials, error) {
	pool, err := loadCAPool(caFile)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}), nil
}

func loadCAPool(caFile string) (*x509.CertPool, error) {
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("CA %s holds no PEM certificates", caFile)
	}
	return pool, nil
}
