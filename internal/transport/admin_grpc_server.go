package transport

import (
	"context"
	"errors"
	"net"
	"strings"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type AdminGRPCServer struct {
	api.UnimplementedAdminServiceServer

	node *raft.Node
}

func NewAdminGRPCServer(node *raft.Node) *AdminGRPCServer {
	return &AdminGRPCServer{node: node}
}

func (s *AdminGRPCServer) ListMembers(_ context.Context, req *api.ListMembersRequest) (*api.ListMembersResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft node is not configured")
	}

	membership := s.node.Membership()
	members := make([]*api.Member, 0, len(membership.Peers))
	for _, peer := range membership.Peers {
		members = append(members, &api.Member{
			Id:      peer.ID,
			Address: peer.Address,
			Role:    string(peer.Role),
		})
	}
	return &api.ListMembersResponse{
		SelfId:   s.node.ID(),
		SelfRole: string(membership.SelfRole),
		Members:  members,
	}, nil
}

func (s *AdminGRPCServer) AddLearner(ctx context.Context, req *api.AddLearnerRequest) (*api.AddLearnerResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "member ID cannot be empty")
	}
	host, port, err := net.SplitHostPort(req.GetAddress())
	if err != nil || strings.TrimSpace(host) == "" || strings.TrimSpace(port) == "" {
		return nil, status.Error(codes.InvalidArgument, "member address must be a nonempty host:port")
	}
	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft node is not configured")
	}
	if s.node.State() != raft.StateLeader {
		return nil, raftProposalStatus(ctx, s.node.NotLeaderError())
	}

	err = s.node.AddLearner(ctx, raft.Peer{
		ID:      req.GetId(),
		Address: req.GetAddress(),
		Role:    raft.MemberLearner,
	})
	if errors.Is(err, raft.ErrInvalidMember) {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if errors.Is(err, raft.ErrMemberConflict) {
		return nil, status.Error(codes.AlreadyExists, err.Error())
	}
	if err != nil {
		return nil, raftProposalStatus(ctx, err)
	}
	return &api.AddLearnerResponse{Success: true}, nil
}
