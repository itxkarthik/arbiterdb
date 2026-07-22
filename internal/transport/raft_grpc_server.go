package transport

import (
	"context"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RaftGRPCServer struct {
	api.UnimplementedRaftServiceServer

	node *raft.Node
}

func NewRaftGRPCServer(node *raft.Node) *RaftGRPCServer {
	return &RaftGRPCServer{
		node: node,
	}
}

func (s *RaftGRPCServer) RequestVote(ctx context.Context, req *api.RequestVoteRequest) (*api.RequestVoteResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}

	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft is not configured")
	}

	response := s.node.HandleRequestVote(
		raft.RequestVoteRequest{
			Term:         req.GetTerm(),
			CandidateID:  req.GetCandidateId(),
			LastLogIndex: req.GetLastLogIndex(),
			LastLogTerm:  req.GetLastLogTerm(),
		},
	)

	return &api.RequestVoteResponse{
		Term:        response.Term,
		VoteGranted: response.VoteGranted,
	}, nil
}

var _ api.RaftServiceServer = (*RaftGRPCServer)(nil)
