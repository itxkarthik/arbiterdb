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

	membership := s.node.MembershipProgress()
	members := make([]*api.Member, 0, len(membership.Members))
	for _, peer := range membership.Members {
		members = append(members, &api.Member{
			Id:             peer.ID,
			Address:        peer.Address,
			Role:           string(peer.Role),
			MatchIndex:     peer.MatchIndex,
			ReplicationLag: peer.ReplicationLag,
			ProgressKnown:  peer.ProgressKnown,
			Ready:          peer.Ready,
		})
	}
	return &api.ListMembersResponse{
		SelfId:      membership.SelfID,
		SelfRole:    string(membership.SelfRole),
		Members:     members,
		IsLeader:    membership.IsLeader,
		Term:        membership.Term,
		CommitIndex: membership.CommitIndex,
	}, nil
}

// WaitLearner never redirects after a wait has started: a leadership change
// aborts that fixed-target observation rather than silently beginning a new one.
func (s *AdminGRPCServer) WaitLearner(ctx context.Context, req *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "member ID cannot be empty")
	}
	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft node is not configured")
	}
	result, err := s.node.WaitLearner(ctx, req.GetId())
	switch {
	case err == nil:
		return &api.WaitLearnerResponse{Id: result.ID, Term: result.Term, TargetIndex: result.TargetIndex, MatchIndex: result.MatchIndex}, nil
	case errors.Is(err, raft.ErrLeadershipLost):
		return nil, status.Error(codes.Aborted, err.Error())
	case errors.Is(err, raft.ErrMemberNotFound):
		return nil, status.Error(codes.NotFound, err.Error())
	case errors.Is(err, raft.ErrNotLearner):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, raft.ErrInvalidMember):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	default:
		return nil, raftProposalStatus(ctx, err)
	}
}

func (s *AdminGRPCServer) PromoteLearner(ctx context.Context, req *api.PromoteLearnerRequest) (*api.PromoteLearnerResponse, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "member ID cannot be empty")
	}
	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft node is not configured")
	}
	err := s.node.PromoteLearner(ctx, req.GetId())
	switch {
	case err == nil:
		return &api.PromoteLearnerResponse{Success: true}, nil
	case errors.Is(err, raft.ErrInvalidMember):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, raft.ErrMemberNotFound):
		return nil, status.Error(codes.NotFound, err.Error())
	case errors.Is(err, raft.ErrNotLearner):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, raft.ErrConfigurationInProgress), errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrNotLeader):
		var notLeader *raft.NotLeaderError
		if errors.As(err, &notLeader) {
			return nil, raftProposalStatus(ctx, notLeader)
		}
		return nil, status.Error(codes.Aborted, err.Error())
	default:
		return nil, raftProposalStatus(ctx, err)
	}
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
