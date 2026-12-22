package transport

import (
	"context"
	"fmt"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// GRPCClient talks to a single node.
type GRPCClient struct {
	conn   *grpc.ClientConn
	client api.KVServiceClient
}

// NewGRPCClient returns a client for the node at address. It dials in
// plaintext unless options set transport credentials.
func NewGRPCClient(address string, options ...grpc.DialOption) (*GRPCClient, error) {
	conn, err := grpc.NewClient(address, append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, options...)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create gRPC client: %w", err)
	}

	return &GRPCClient{
		conn:   conn,
		client: api.NewKVServiceClient(conn),
	}, nil
}

// Close closes the connection.
func (c *GRPCClient) Close() error {
	return c.conn.Close()
}

// Put sets key to value on the node.
func (c *GRPCClient) Put(ctx context.Context, key string, value string) (bool, error) {
	resp, err := c.client.Put(ctx, &api.PutRequest{
		Key:   key,
		Value: value,
	})
	if err != nil {
		return false, err
	}
	return resp.GetSuccess(), nil
}

// Status returns the node's status.
func (c *GRPCClient) Status(ctx context.Context) (*api.StatusResponse, error) {
	return c.client.Status(ctx, &api.StatusRequest{})
}

// Get returns key's value and whether it exists.
func (c *GRPCClient) Get(ctx context.Context, key string) (string, bool, error) {
	resp, err := c.client.Get(ctx, &api.GetRequest{
		Key: key,
	})
	if err != nil {
		return "", false, err
	}
	return resp.GetValue(), resp.GetExists(), nil
}

// Delete removes key on the node.
func (c *GRPCClient) Delete(ctx context.Context, key string) (bool, error) {
	resp, err := c.client.Delete(ctx, &api.DeleteRequest{
		Key: key,
	})
	if err != nil {
		return false, err
	}
	return resp.GetSuccess(), nil
}
