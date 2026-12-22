package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Client errors.
var (
	ErrNoClusterAddresses = errors.New("no cluster addresses configured")
	ErrLeaderUnavailable  = errors.New("leader is unavailable")
)

// ClusterClient talks to a cluster, following redirects to the leader.
type ClusterClient struct {
	mu sync.Mutex

	addresses     []string
	leaderAddress string
	connections   map[string]*grpc.ClientConn
	clients       map[string]api.KVServiceClient
	dialOptions   []grpc.DialOption
}

// NewClusterClient returns a client that tries addresses to find the leader.
// It dials in plaintext unless options set transport credentials.
func NewClusterClient(addresses []string, options ...grpc.DialOption) (*ClusterClient, error) {
	if len(addresses) == 0 {
		return nil, ErrNoClusterAddresses
	}
	return &ClusterClient{
		addresses:   append([]string(nil), addresses...),
		dialOptions: append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, options...),
		connections: make(map[string]*grpc.ClientConn),
		clients:     make(map[string]api.KVServiceClient),
	}, nil
}

// Close closes every connection the client opened.
func (c *ClusterClient) Close() error {
	c.mu.Lock()
	connections := c.connections
	c.connections = make(map[string]*grpc.ClientConn)
	c.clients = make(map[string]api.KVServiceClient)
	c.mu.Unlock()

	var errs []error
	for _, connection := range connections {
		if err := connection.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Put sets key to value and reports whether the cluster applied it.
func (c *ClusterClient) Put(ctx context.Context, key, value string) (bool, error) {
	requestID, err := newRequestID()
	if err != nil {
		return false, err
	}
	var success bool
	err = c.executeKV(ctx, func(ctx context.Context, client api.KVServiceClient, options ...grpc.CallOption) error {
		response, err := client.Put(ctx, &api.PutRequest{Key: key, Value: value, RequestId: requestID}, options...)
		if err == nil {
			success = response.GetSuccess()
		}
		return err
	})
	return success, err
}

func newRequestID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("generate request ID: %w", err)
	}
	return hex.EncodeToString(bytes), nil
}

// Get returns key's value and whether it exists, read linearizably.
func (c *ClusterClient) Get(ctx context.Context, key string) (string, bool, error) {
	var value string
	var exists bool
	err := c.executeKV(ctx, func(ctx context.Context, client api.KVServiceClient, options ...grpc.CallOption) error {
		response, err := client.Get(ctx, &api.GetRequest{Key: key}, options...)
		if err == nil {
			value = response.GetValue()
			exists = response.GetExists()
		}
		return err
	})
	return value, exists, err
}

// Delete removes key and reports whether the cluster applied it.
func (c *ClusterClient) Delete(ctx context.Context, key string) (bool, error) {
	requestID, err := newRequestID()
	if err != nil {
		return false, err
	}
	var success bool
	err = c.executeKV(ctx, func(ctx context.Context, client api.KVServiceClient, options ...grpc.CallOption) error {
		response, err := client.Delete(ctx, &api.DeleteRequest{Key: key, RequestId: requestID}, options...)
		if err == nil {
			success = response.GetSuccess()
		}
		return err
	})
	return success, err
}

type kvOperation func(context.Context, api.KVServiceClient, ...grpc.CallOption) error

func (c *ClusterClient) executeKV(ctx context.Context, operation kvOperation) error {
	return c.executeTarget(ctx, func(ctx context.Context, address string, options ...grpc.CallOption) error {
		client, err := c.clientFor(address)
		if err != nil {
			return err
		}
		return operation(ctx, client, options...)
	})
}

type targetOperation func(context.Context, string, ...grpc.CallOption) error

func (c *ClusterClient) executeTarget(ctx context.Context, operation targetOperation) error {
	attempted := make(map[string]bool)
	target := c.initialTarget()
	maxAttempts := len(c.addresses) + 2

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if target == "" || attempted[target] {
			target = c.nextUntried(attempted)
			if target == "" {
				return ErrLeaderUnavailable
			}
		}
		attempted[target] = true

		var headers metadata.MD
		err := operation(ctx, target, grpc.Header(&headers))
		if err == nil {
			c.setLeader(target)
			return nil
		}
		leader, hinted := leaderHint(err, headers)
		switch {
		case hinted && leader != "":
			c.setLeader(leader)
			target = leader
			attempted[leader] = false
		case hinted || retryable(err):
			target = ""
		default:
			// Includes FailedPrecondition without the not-leader header: a real
			// rejection (for example "member is not a learner") the caller must see.
			return err
		}

		if err := waitRetry(ctx, retryDelay(attempt)); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w after %d attempts", ErrLeaderUnavailable, maxAttempts)
}

func (c *ClusterClient) clientFor(address string) (api.KVServiceClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client := c.clients[address]; client != nil {
		return client, nil
	}
	connection, err := grpc.NewClient(address, c.dialOptions...)
	if err != nil {
		return nil, err
	}
	client := api.NewKVServiceClient(connection)
	c.connections[address] = connection
	c.clients[address] = client
	return client, nil
}

func (c *ClusterClient) initialTarget() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leaderAddress != "" {
		return c.leaderAddress
	}
	return c.addresses[0]
}
func (c *ClusterClient) setLeader(address string) {
	c.mu.Lock()
	c.leaderAddress = address
	c.mu.Unlock()
}
func (c *ClusterClient) nextUntried(attempted map[string]bool) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, address := range c.addresses {
		if !attempted[address] {
			return address
		}
	}
	return ""
}

func leaderHint(err error, headers metadata.MD) (string, bool) {
	if status.Code(err) != codes.FailedPrecondition {
		return "", false
	}
	kind := headers.Get("arbiterdb-error")
	if len(kind) == 0 || kind[0] != "not-leader" {
		return "", false
	}
	addresses := headers.Get("arbiterdb-leader-address")
	if len(addresses) == 0 {
		return "", true
	}
	return addresses[0], true
}

// retryable reports transport failures worth trying on another node. Not-leader
// FailedPrecondition responses are recognised separately by leaderHint.
func retryable(err error) bool {
	return status.Code(err) == codes.Unavailable
}
func retryDelay(attempt int) time.Duration {
	delay := time.Duration(attempt+1) * 50 * time.Millisecond
	if delay > 300*time.Millisecond {
		return 300 * time.Millisecond
	}
	return delay
}
func waitRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
