package transport

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GRPCServer struct {
	api.UnimplementedKVServiceServer

	store *kv.Store
	wal   *wal.WAL
	mu    sync.Mutex
}

func NewGRPCServer(store *kv.Store, walLog *wal.WAL) *GRPCServer {
	return &GRPCServer{
		store: store,
		wal:   walLog,
	}
}

func (s *GRPCServer) Put(_ context.Context, req *api.PutRequest) (*api.PutResponse, error) {
	key := req.GetKey()
	value := req.GetValue()

	if err := validateKey(key); err != nil {
		return nil, err
	}
	if strings.ContainsAny(value, "\r\n") {
		return nil, status.Error(
			codes.InvalidArgument,
			"value cannot contain newline characters",
		)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	record := "PUT " + key + " " + value

	if err := s.wal.Append(record); err != nil {
		return nil, status.Errorf(
			codes.InvalidArgument,
			"failed to append record to WAL: %v",
			err,
		)
	}
	s.store.Put(key, value)

	return &api.PutResponse{Success: true}, nil
}

func (s *GRPCServer) Get(_ context.Context, req *api.GetRequest) (*api.GetResponse, error) {
	key := req.GetKey()

	if err := validateKey(key); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	value, exists := s.store.Get(key)

	return &api.GetResponse{Value: value, Exists: exists}, nil
}

func (s *GRPCServer) Delete(_ context.Context, req *api.DeleteRequest) (*api.DeleteResponse, error) {
	key := req.GetKey()

	if err := validateKey(key); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	record := "DELETE " + key

	if err := s.wal.Append(record); err != nil {
		return nil, status.Errorf(
			codes.InvalidArgument,
			"failed to append record to WAL: %v",
			err,
		)
	}
	s.store.Delete(key)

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

func (s *GRPCServer) Recover() error {
	records, err := s.wal.Replay()
	if err != nil {
		return  err
	}

	for _, record := range records {
		if err := s.applyRecoveredRecord(record); err != nil {
			return err
		}
	}
	return nil
}

func (s *GRPCServer) applyRecoveredRecord(record string) error {
	parts := strings.SplitN(record, " ", 3)

	if len(parts) == 0 || parts[0] == "" {
		return nil
	}

	switch parts[0] {
	case "PUT":
		if len(parts) != 3 {
			return fmt.Errorf("invalid WAL PUT record: %q", record)
		}

		key, value := parts[1], parts[2]

		if err := validateKey(key); err != nil {
			return fmt.Errorf("invalid WAL record %q: %w", record, err)
		}

		s.store.Put(key, value)
		return nil

	case "DELETE":
		if len(parts) != 2 {
			return fmt.Errorf("invalid WAL DELETE record %q", record)
		}

		key := parts[1]

		if err := validateKey(key); err != nil {
			return fmt.Errorf("invalid WAL record %q: %w", record, err)
		}

		s.store.Delete(key)
		return nil

	default:
		return fmt.Errorf("unknown WAL record command: %q", parts[0])
	}
}