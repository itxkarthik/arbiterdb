package transport

import (
	"context"
	"errors"
	"strings"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GRPCServer struct {
	api.UnimplementedKVServiceServer

	store *kv.Store
	node  *raft.Node
}

func NewGRPCServer(store *kv.Store, node *raft.Node) *GRPCServer {
	return &GRPCServer{
		store: store,
		node:  node,
	}
}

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

	if s.node == nil {
		return nil, status.Error(
			codes.FailedPrecondition,
			"Raft node is not configured",
		)
	}
	_, err := s.node.Propose(
		ctx,
		raft.Command{
			Type:  raft.CommandPut,
			Key:   req.GetKey(),
			Value: req.GetValue(),
		},
	)
	if err != nil {
		return nil, raftProposalStatus(err)
	}
	return &api.PutResponse{Success: true}, nil
}

func (s *GRPCServer) Get(_ context.Context, req *api.GetRequest) (*api.GetResponse, error) {
	if req == nil {
		return nil, status.Error(
			codes.InvalidArgument,
			"request cannot be nil",
		)
	}

	if err := validateKey(req.GetKey()); err != nil {
		return nil, err
	}

	if s.store == nil {
		return nil, status.Error(
			codes.FailedPrecondition,
			"KV store is not configured",
		)
	}
	
	value, exists := s.store.Get(req.GetKey())

	return &api.GetResponse{Value: value, Exists: exists}, nil
}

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
	if s.node == nil {
		return nil, status.Error(
			codes.FailedPrecondition,
			"Raft node is not configured",
		)
	}

	_, err := s.node.Propose(
		ctx,
		raft.Command{
			Type: raft.CommandDelete,
			Key: req.GetKey(),
		},
	)
	if err != nil {
		return nil, raftProposalStatus(err)
	}
	return &api.DeleteResponse{Success: true}, nil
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

func raftProposalStatus(err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return status.Error(
			codes.FailedPrecondition,
			err.Error(),
		)
	case errors.Is(err, raft.ErrNotCommitted):
		return status.Error(
			codes.Unavailable,
			err.Error(),
		)
	case errors.Is(err, raft.ErrNotApplied):
		return status.Error(
			codes.Internal,
			err.Error(),
		)
	case errors.Is(err, raft.ErrStateMachineUnavailable):
		return status.Error(
			codes.FailedPrecondition,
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