package transport

import (
	"context"
	"fmt"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// PromoteLearner routes an idempotent promotion through the leader. If a joint
// transition was committed before a prior response was lost, the leader resumes it.
func (c *ClusterClient) PromoteLearner(ctx context.Context, id string) error {
	return c.executeTarget(ctx, func(ctx context.Context, target string, options ...grpc.CallOption) error {
		admin, err := c.adminForAddress(target)
		if err != nil {
			return err
		}
		response, err := admin.PromoteLearner(ctx, &api.PromoteLearnerRequest{Id: id}, options...)
		if err != nil {
			return err
		}
		if !response.GetSuccess() {
			return status.Error(codes.Internal, "PROMOTE-LEARNER operation failed")
		}
		return nil
	})
}

// RemoveMember routes a removal through the leader. When the leader removes
// itself it steps down mid-way; the retry on the new leader finishes the job.
func (c *ClusterClient) RemoveMember(ctx context.Context, id string) error {
	return c.executeTarget(ctx, func(ctx context.Context, target string, options ...grpc.CallOption) error {
		admin, err := c.adminForAddress(target)
		if err != nil {
			return err
		}
		response, err := admin.RemoveMember(ctx, &api.RemoveMemberRequest{Id: id}, options...)
		if err != nil {
			return err
		}
		if !response.GetSuccess() {
			return status.Error(codes.Internal, "REMOVE-MEMBER operation failed")
		}
		return nil
	})
}

// ChangeVoters routes a voter-set change through the leader. A replaced leader
// steps down mid-way; the retry on the new leader finishes the change.
func (c *ClusterClient) ChangeVoters(ctx context.Context, voters []string) error {
	return c.executeTarget(ctx, func(ctx context.Context, target string, options ...grpc.CallOption) error {
		admin, err := c.adminForAddress(target)
		if err != nil {
			return err
		}
		response, err := admin.ChangeVoters(ctx, &api.ChangeVotersRequest{Voters: voters}, options...)
		if err != nil {
			return err
		}
		if !response.GetSuccess() {
			return status.Error(codes.Internal, "CHANGE-VOTERS operation failed")
		}
		return nil
	})
}

// AddLearner asks the leader to add a non-voting member.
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

// WaitLearner follows only initial not-leader responses. In particular, an
// Unavailable response may interrupt an already-running wait and must not cause
// a transparent retry with a different term or commit-index target.
func (c *ClusterClient) WaitLearner(ctx context.Context, id string) (*api.WaitLearnerResponse, error) {
	target := c.initialTarget()
	attempted := make(map[string]bool)
	maxAttempts := len(c.addresses) + 2
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if target == "" {
			target = c.nextUntried(attempted)
			if target == "" {
				return nil, ErrLeaderUnavailable
			}
		}
		attempted[target] = true
		admin, err := c.adminForAddress(target)
		if err != nil {
			return nil, err
		}
		var headers metadata.MD
		response, err := admin.WaitLearner(ctx, &api.WaitLearnerRequest{Id: id}, grpc.Header(&headers))
		if err == nil {
			c.setLeader(target)
			return response, nil
		}
		leader, hinted := leaderHint(err, headers)
		if !hinted {
			return nil, err
		}
		target = leader
		if leader != "" {
			c.setLeader(leader)
		}
		if err := waitRetry(ctx, retryDelay(attempt)); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("%w after %d attempts", ErrLeaderUnavailable, maxAttempts)
}

// Admin RPCs reuse the same connection cache as KV RPCs.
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
