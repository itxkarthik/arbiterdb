// Package transport contains the gRPC servers and clients for the client KV,
// Raft peer, and admin APIs, plus the Prometheus metrics handler.
package transport

import (
	"context"
	"errors"
	"strings"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// GRPCServer serves the client KV API.
type GRPCServer struct {
	api.UnimplementedKVServiceServer

	store *kv.Store
	node  *raft.Node
}

// NewGRPCServer returns a KV server for store, replicated by node.
func NewGRPCServer(store *kv.Store, node *raft.Node) *GRPCServer {
	return &GRPCServer{
		store: store,
		node:  node,
	}
}

// Put replicates a write through Raft and returns once it is applied.
func (s *GRPCServer) Put(ctx context.Context, req *api.PutRequest) (*api.PutResponse, error) {
	if req == nil {
		return nil, status.Error(
			codes.InvalidArgument,
			"request cannot be nil",
		)
	}

	if err := validateKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := validateCommandSize(req.GetKey(), req.GetValue(), req.GetRequestId()); err != nil {
		return nil, err
	}

	if s.node == nil {
		return nil, status.Error(
			codes.FailedPrecondition,
			"Raft node is not configured",
		)
	}
	_, err := s.node.Propose(
		ctx,
		raft.Command{
			RequestID: req.GetRequestId(),
			Type:      raft.CommandPut,
			Key:       req.GetKey(),
			Value:     req.GetValue(),
		},
	)
	if err != nil {
		return nil, raftProposalStatus(ctx, err)
	}
	return &api.PutResponse{Success: true}, nil
}

// Status returns the node's Raft status.
func (s *GRPCServer) Status(_ context.Context, req *api.StatusRequest) (*api.StatusResponse, error) {
	if req == nil {
		return nil, status.Error(
			codes.InvalidArgument,
			"request cannot be nil",
		)
	}
	if s.node == nil {
		return nil, status.Error(
			codes.FailedPrecondition,
			"Raft node is not configured",
		)
	}

	nodeStatus := s.node.Status()
	return &api.StatusResponse{
		Id:            nodeStatus.ID,
		State:         nodeStatus.State.String(),
		Term:          nodeStatus.Term,
		LeaderId:      nodeStatus.LeaderID,
		LeaderAddress: nodeStatus.LeaderAddress,
		CommitIndex:   nodeStatus.CommitIndex,
		LastApplied:   nodeStatus.LastApplied,
	}, nil
}

// Get answers from the leader after a ReadIndex check, so reads are
// linearizable.
func (s *GRPCServer) Get(ctx context.Context, req *api.GetRequest) (*api.GetResponse, error) {
	if req == nil {
		return nil, status.Error(
			codes.InvalidArgument,
			"request cannot be nil",
		)
	}

	if err := validateKey(req.GetKey()); err != nil {
		return nil, err
	}

	if s.node == nil {
		return nil, status.Error(codes.FailedPrecondition, "Raft node is not configured")
	}
	if s.store == nil {
		return nil, status.Error(
			codes.FailedPrecondition,
			"KV store is not configured",
		)
	}

	// ReadIndex: only a confirmed leader with everything acknowledged applied
	// may answer, so a deposed or brand-new leader cannot return stale data.
	if _, err := s.node.LinearizableRead(ctx); err != nil {
		return nil, raftProposalStatus(ctx, err)
	}
	value, exists := s.store.Get(req.GetKey())

	return &api.GetResponse{Value: value, Exists: exists}, nil
}

// Delete replicates a delete through Raft and returns once it is applied.
func (s *GRPCServer) Delete(ctx context.Context, req *api.DeleteRequest) (*api.DeleteResponse, error) {
	if req == nil {
		return nil, status.Error(
			codes.InvalidArgument,
			"request cannot be nil",
		)
	}
	if err := validateKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := validateCommandSize(req.GetKey(), req.GetRequestId()); err != nil {
		return nil, err
	}
	if s.node == nil {
		return nil, status.Error(
			codes.FailedPrecondition,
			"Raft node is not configured",
		)
	}

	_, err := s.node.Propose(
		ctx,
		raft.Command{
			RequestID: req.GetRequestId(),
			Type:      raft.CommandDelete,
			Key:       req.GetKey(),
		},
	)
	if err != nil {
		return nil, raftProposalStatus(ctx, err)
	}
	return &api.DeleteResponse{Success: true}, nil
}

// MaxCommandBytes caps a client command's key, value and request ID together,
// keeping every log entry far below MaxRaftMessageBytes so one write can never
// produce an AppendEntries message followers must reject.
const MaxCommandBytes = 1 << 20

func validateCommandSize(fields ...string) error {
	size := 0
	for _, field := range fields {
		size += len(field)
	}
	if size > MaxCommandBytes {
		return status.Errorf(codes.InvalidArgument, "command is %d bytes, limit is %d", size, MaxCommandBytes)
	}
	return nil
}

func validateKey(key string) error {
	if key == "" {
		return status.Error(
			codes.InvalidArgument,
			"key cannot be empty",
		)
	}

	if strings.ContainsAny(key, " \t\r\n") {
		return status.Error(
			codes.InvalidArgument,
			"key cannot contain whitespace characters",
		)
	}
	return nil
}

func raftProposalStatus(ctx context.Context, err error) error {
	var notLeader *raft.NotLeaderError
	if errors.As(err, &notLeader) {
		_ = grpc.SetHeader(ctx, metadata.Pairs(
			"arbiterdb-error", "not-leader",
			"arbiterdb-leader-id", notLeader.LeaderID,
			"arbiterdb-leader-address", notLeader.LeaderAddress,
		))
		return status.Error(codes.FailedPrecondition, notLeader.Error())
	}
	switch {
	case errors.Is(err, raft.ErrNotCommitted), errors.Is(err, raft.ErrLeaderNotReady):
		return status.Error(
			codes.Unavailable,
			err.Error(),
		)
	case errors.Is(err, raft.ErrNotApplied):
		return status.Error(
			codes.Internal,
			err.Error(),
		)

	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(
			codes.DeadlineExceeded,
			err.Error(),
		)
	case errors.Is(err, context.Canceled):
		return status.Error(
			codes.Canceled,
			err.Error(),
		)
	default:
		return status.Error(
			codes.Internal,
			err.Error(),
		)
	}
}
