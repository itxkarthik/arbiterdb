package transport

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// MaxRaftMessageBytes bounds Raft RPCs on both client and server; gRPC's 4 MiB
// default rejects large catch-up batches. Snapshots stream in chunks, so only
// the single-message fallback for peers without streaming is bound by it.
const MaxRaftMessageBytes = 64 << 20

// GRPCRaftTransport is a raft.RaftTransport over gRPC.
type GRPCRaftTransport struct {
	mu sync.Mutex

	conns   map[string]*grpc.ClientConn
	clients map[string]api.RaftServiceClient

	dialOptions []grpc.DialOption
	closed      bool
}

// NewGRPCRaftTransport returns a transport that dials peers with options.
func NewGRPCRaftTransport(options ...grpc.DialOption) *GRPCRaftTransport {
	if len(options) == 0 {
		options = []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}
	}
	options = append(slices.Clone(options), grpc.WithDefaultCallOptions(
		grpc.MaxCallSendMsgSize(MaxRaftMessageBytes),
		grpc.MaxCallRecvMsgSize(MaxRaftMessageBytes),
	))

	return &GRPCRaftTransport{
		conns:       make(map[string]*grpc.ClientConn),
		clients:     make(map[string]api.RaftServiceClient),
		dialOptions: options,
	}
}

// RequestVote sends req to peer.
func (t *GRPCRaftTransport) RequestVote(ctx context.Context, peer string, req raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	client, err := t.clientFor(peer)
	if err != nil {
		return raft.RequestVoteResponse{}, err
	}
	resp, err := client.RequestVote(ctx, &api.RequestVoteRequest{
		Term:         req.Term,
		CandidateId:  req.CandidateID,
		LastLogIndex: req.LastLogIndex,
		LastLogTerm:  req.LastLogTerm,
		PreVote:      req.PreVote,
	})
	if err != nil {
		return raft.RequestVoteResponse{}, fmt.Errorf(
			"request vote from peer %q: %w", peer, err,
		)
	}

	return raft.RequestVoteResponse{
		Term:        resp.GetTerm(),
		VoteGranted: resp.GetVoteGranted(),
	}, nil
}

func (t *GRPCRaftTransport) clientFor(peer string) (api.RaftServiceClient, error) {
	if strings.TrimSpace(peer) == "" {
		return nil, fmt.Errorf("peer address cannot be empty")
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return nil, fmt.Errorf("gRPC Raft transport is closed")
	}

	if client, exists := t.clients[peer]; exists {
		return client, nil
	}

	conn, err := grpc.NewClient(peer, t.dialOptions...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to peer %q: %w", peer, err)
	}

	client := api.NewRaftServiceClient(conn)
	t.conns[peer] = conn
	t.clients[peer] = client
	return client, nil
}

// Close closes every peer connection.
func (t *GRPCRaftTransport) Close() error {
	t.mu.Lock()

	if t.closed {
		t.mu.Unlock()
		return nil
	}

	t.closed = true

	conns := make([]*grpc.ClientConn, 0, len(t.conns))
	for _, conn := range t.conns {
		conns = append(conns, conn)
	}
	t.conns = nil
	t.clients = nil

	t.mu.Unlock()

	var closeErrors []error

	for _, conn := range conns {
		if err := conn.Close(); err != nil {
			closeErrors = append(closeErrors, err)
		}
	}
	return errors.Join(closeErrors...)
}

// InstallSnapshot streams req to peer in chunks.
func (t *GRPCRaftTransport) InstallSnapshot(ctx context.Context, peer string, req raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	client, err := t.clientFor(peer)
	if err != nil {
		return raft.InstallSnapshotResponse{}, err
	}

	resp, err := streamSnapshot(ctx, client, req)
	if status.Code(err) != codes.Unimplemented {
		if err != nil {
			return raft.InstallSnapshotResponse{}, fmt.Errorf("stream snapshot to peer %q: %w", peer, err)
		}
		return raft.InstallSnapshotResponse{Term: resp.GetTerm()}, nil
	}
	// A peer without the streaming RPC still accepts one whole message.
	resp, err = client.InstallSnapshot(ctx, &api.InstallSnapshotRequest{
		Term:               req.Term,
		LeaderId:           req.LeaderID,
		LastIncludedIndex:  req.LastIncludedIndex,
		LastIncludedTerm:   req.LastIncludedTerm,
		Data:               append([]byte(nil), req.Data...),
		LearnerRecords:     append([]byte(nil), req.LearnerRecords...),
		VoterConfiguration: append([]byte(nil), req.VoterConfiguration...),
		Peers:              append([]byte(nil), req.Peers...),
	})
	if err != nil {
		return raft.InstallSnapshotResponse{}, fmt.Errorf("install snapshot on peer %q: %w", peer, err)
	}
	return raft.InstallSnapshotResponse{Term: resp.GetTerm()}, nil
}

// AppendEntries sends req to peer.
func (t *GRPCRaftTransport) AppendEntries(ctx context.Context, peer string, req raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	client, err := t.clientFor(peer)
	if err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	entries := make([]*api.RaftLogEntry, 0, len(req.Entries))

	for _, entry := range req.Entries {
		entries = append(entries, raftLogEntryToProto(entry))
	}

	resp, err := client.AppendEntries(
		ctx,
		&api.AppendEntriesRequest{
			Term:         req.Term,
			LeaderId:     req.LeaderID,
			PrevLogIndex: req.PrevLogIndex,
			PrevLogTerm:  req.PrevLogTerm,
			Entries:      entries,
			LeaderCommit: req.LeaderCommit,
		},
	)

	if err != nil {
		return raft.AppendEntriesResponse{}, fmt.Errorf("append entries to peer %q: %w", peer, err)
	}

	return raft.AppendEntriesResponse{
		Term:          resp.GetTerm(),
		Success:       resp.GetSuccess(),
		ConflictIndex: resp.GetConflictIndex(),
		ConflictTerm:  resp.GetConflictTerm(),
	}, nil
}

var _ raft.VoteTransport = (*GRPCRaftTransport)(nil)
var _ raft.AppendEntriesTransport = (*GRPCRaftTransport)(nil)
var _ raft.InstallSnapshotTransport = (*GRPCRaftTransport)(nil)
var _ raft.RaftTransport = (*GRPCRaftTransport)(nil)
