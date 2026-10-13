package transport

import (
	"context"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (c *ClusterClient) AddLearner(ctx context.Context, id, address string) error {
	return c.executeTarget(ctx, func(ctx context.Context, target string, options ...grpc.CallOption) error {
		admin, err := c.adminForAddress(target)
		if err != nil {
			return err
		}
		response, err := admin.AddLearner(ctx, &api.AddLearnerRequest{Id: id, Address: address}, options...)
		if err != nil {
			return err
		}
		if !response.GetSuccess() {
			return status.Error(codes.Internal, "ADD-LEARNER operation failed")
		}
		return nil
	})
}

// ListMembers reads the first bootstrap node's local membership without changing
// the cached leader used by writes.
func (c *ClusterClient) ListMembers(ctx context.Context) (*api.ListMembersResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	admin, err := c.adminForAddress(c.addresses[0])
	if err != nil {
		return nil, err
	}
	return admin.ListMembers(ctx, &api.ListMembersRequest{})
}

// Admin RPCs reuse the same target executor and connection cache as KV RPCs.
func (c *ClusterClient) adminForAddress(address string) (api.AdminServiceClient, error) {
	if _, err := c.clientFor(address); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if connection := c.connections[address]; connection != nil {
		return api.NewAdminServiceClient(connection), nil
	}
	return nil, status.Error(codes.Unavailable, "admin connection is no longer cached")
}
