package transport

import (
	"context"
	"fmt"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type GRPCClient struct {
	conn   *grpc.ClientConn
	client api.KVServiceClient
}

func NewGRPCClient(address string) (*GRPCClient, error) {
	conn, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create gRPC client: %w", err)
	}

	return &GRPCClient{
		conn:   conn,
		client: api.NewKVServiceClient(conn),
	}, nil
}

func (c *GRPCClient) Close() error {
	return c.conn.Close()
}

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

func (c *GRPCClient) Status(ctx context.Context) (*api.StatusResponse, error) {
	return c.client.Status(ctx, &api.StatusRequest{})
}

func (c *GRPCClient) Get(ctx context.Context, key string) (string, bool, error) {
	resp, err := c.client.Get(ctx, &api.GetRequest{
		Key: key,
	})
	if err != nil {
		return "", false, err
	}
	return resp.GetValue(), resp.GetExists(), nil
}

func (c *GRPCClient) Delete(ctx context.Context, key string) (bool, error) {
	resp, err := c.client.Delete(ctx, &api.DeleteRequest{
		Key: key,
	})
	if err != nil {
		return false, err
	}
	return resp.GetSuccess(), nil
}
