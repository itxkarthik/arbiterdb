package transport

import (
	"context"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RaftGRPCServer serves the Raft RPCs between members.
type RaftGRPCServer struct {
	api.UnimplementedRaftServiceServer

	node *raft.Node
	// snapshotSlot admits one snapshot stream at a time, so open transfers
	// cannot hold more than one spool file.
	snapshotSlot chan struct{}
	// spoolDir holds incoming snapshot streams; empty means os.TempDir.
	spoolDir string
}

// NewRaftGRPCServer returns a Raft server for node.
func NewRaftGRPCServer(node *raft.Node) *RaftGRPCServer {
	return &RaftGRPCServer{
		node:         node,
		snapshotSlot: make(chan struct{}, 1),
	}
}

// RequestVote passes a vote request to the node.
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
			PreVote:      req.GetPreVote(),
		},
	)

	return &api.RequestVoteResponse{
		Term:        response.Term,
		VoteGranted: response.VoteGranted,
	}, nil
}

// InstallSnapshot passes a snapshot to the node.
func (s *RaftGRPCServer) InstallSnapshot(ctx context.Context, req *api.InstallSnapshotRequest) (*api.InstallSnapshotResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft is not configured")
	}

	response, err := s.node.HandleInstallSnapshot(ctx, raft.InstallSnapshotRequest{
		Term:               req.GetTerm(),
		LeaderID:           req.GetLeaderId(),
		LastIncludedIndex:  req.GetLastIncludedIndex(),
		LastIncludedTerm:   req.GetLastIncludedTerm(),
		Data:               append([]byte(nil), req.GetData()...),
		LearnerRecords:     append([]byte(nil), req.GetLearnerRecords()...),
		VoterConfiguration: append([]byte(nil), req.GetVoterConfiguration()...),
		Peers:              append([]byte(nil), req.GetPeers()...),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "handle InstallSnapshot: %v", err)
	}
	return &api.InstallSnapshotResponse{Term: response.Term}, nil
}

// AppendEntries passes entries or a heartbeat to the node.
func (s *RaftGRPCServer) AppendEntries(ctx context.Context, req *api.AppendEntriesRequest) (*api.AppendEntriesResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}

	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft is not configured")
	}

	entries := make([]raft.LogEntry, 0, len(req.GetEntries()))

	for _, protoEntry := range req.GetEntries() {
		entry, err := protoLogEntryToRaft(protoEntry)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid entry: %v", err)
		}
		entries = append(entries, entry)
	}

	response := s.node.HandleAppendEntries(
		raft.AppendEntriesRequest{
			Term:         req.GetTerm(),
			LeaderID:     req.GetLeaderId(),
			PrevLogIndex: req.GetPrevLogIndex(),
			PrevLogTerm:  req.GetPrevLogTerm(),
			Entries:      entries,
			LeaderCommit: req.GetLeaderCommit(),
		},
	)

	return &api.AppendEntriesResponse{
		Term:          response.Term,
		Success:       response.Success,
		ConflictIndex: response.ConflictIndex,
		ConflictTerm:  response.ConflictTerm,
	}, nil
}

var _ api.RaftServiceServer = (*RaftGRPCServer)(nil)
