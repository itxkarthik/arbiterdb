package statemachine

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

var (
	ErrStoreUnavailable = errors.New("KV Store is not configured")
	ErrWALUnavailable   = errors.New("WAL is not configured")
)

type WALRecord struct {
	Index   uint64       `json:"index"`
	Term    uint64       `json:"term"`
	Command raft.Command `json:"command"`
}

type snapshotState struct {
	Data            []byte   `json:"data"`
	AppliedRequests []string `json:"applied_requests"`
}

type KVStateMachine struct {
	mu              sync.Mutex
	store           *kv.Store
	wal             *wal.WAL
	appliedRequests map[string]struct{}
}

func NewKVStateMachine(store *kv.Store, walLog *wal.WAL) *KVStateMachine {
	return &KVStateMachine{
		store:           store,
		wal:             walLog,
		appliedRequests: make(map[string]struct{}),
	}
}

func (s *KVStateMachine) Apply(command raft.Command) error {
	return s.ApplyAt(0, 0, command)
}

func (s *KVStateMachine) ApplyAt(index uint64, term uint64, command raft.Command) error {
	if err := s.validate(); err != nil {
		return err
	}
	if err := command.Validate(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if command.RequestID != "" {
		if _, exists := s.appliedRequests[command.RequestID]; exists {
			return nil
		}
	}

	record, err := json.Marshal(WALRecord{Index: index, Term: term, Command: command})
	if err != nil {
		return fmt.Errorf("encode command: %w", err)
	}

	// WAL first, state-machine mutation second.
	if err := s.wal.Append(string(record)); err != nil {
		return fmt.Errorf("append to WAL: %w", err)
	}
	if err := s.applyWithoutWAL(command); err != nil {
		return err
	}
	if command.RequestID != "" {
		s.appliedRequests[command.RequestID] = struct{}{}
	}
	return nil
}

func (s *KVStateMachine) applyWithoutWAL(command raft.Command) error {
	switch command.Type {
	case raft.CommandPut:
		s.store.Put(command.Key, command.Value)
		return nil
	case raft.CommandDelete:
		s.store.Delete(command.Key)
		return nil
	default:
		return fmt.Errorf("unknown command type: %d", command.Type)
	}
}

var _ raft.StateMachine = (*KVStateMachine)(nil)

func (s *KVStateMachine) Snapshot() ([]byte, error) {
	if err := s.validate(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := s.store.Snapshot()
	if err != nil {
		return nil, err
	}
	requestIDs := make([]string, 0, len(s.appliedRequests))
	for requestID := range s.appliedRequests {
		requestIDs = append(requestIDs, requestID)
	}
	return json.Marshal(snapshotState{Data: data, AppliedRequests: requestIDs})
}

func (s *KVStateMachine) RestoreSnapshot(data []byte) error {
	if err := s.validate(); err != nil {
		return err
	}
	var state snapshotState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("decode state-machine snapshot: %w", err)
	}
	if err := s.store.RestoreSnapshot(state.Data); err != nil {
		return err
	}
	s.mu.Lock()
	s.appliedRequests = make(map[string]struct{}, len(state.AppliedRequests))
	for _, requestID := range state.AppliedRequests {
		s.appliedRequests[requestID] = struct{}{}
	}
	s.mu.Unlock()
	return nil
}

func (s *KVStateMachine) Recover() error {
	return s.RecoverAfter(0)
}

func (s *KVStateMachine) RecoverAfter(lastIncludedIndex uint64) error {
	if err := s.validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	records, err := s.wal.Replay()
	if err != nil {
		return fmt.Errorf("replay state-machine WAL: %w", err)
	}
	for index, record := range records {
		walRecord, command, err := decodeWALRecord(record)
		if err != nil {
			return fmt.Errorf("decode WAL record %d: %w", index, err)
		}
		if lastIncludedIndex > 0 && walRecord.Index == 0 {
			return fmt.Errorf("cannot replay legacy unindexed WAL record %d after snapshot", index)
		}
		if walRecord.Index > 0 && walRecord.Index <= lastIncludedIndex {
			continue
		}
		if command.RequestID != "" {
			if _, exists := s.appliedRequests[command.RequestID]; exists {
				continue
			}
		}
		if err := s.applyWithoutWAL(command); err != nil {
			return fmt.Errorf("apply WAL record %d: %w", index, err)
		}
		if command.RequestID != "" {
			s.appliedRequests[command.RequestID] = struct{}{}
		}
	}
	return nil
}

func decodeWALRecord(record string) (WALRecord, raft.Command, error) {
	var walRecord WALRecord
	if err := json.Unmarshal([]byte(record), &walRecord); err == nil && walRecord.Command.Validate() == nil {
		return walRecord, walRecord.Command, nil
	}

	var command raft.Command
	if err := json.Unmarshal([]byte(record), &command); err == nil {
		if validateErr := command.Validate(); validateErr == nil {
			return WALRecord{Command: command}, command, nil
		}
	}
	// Compatibility with the previous plain-text WAL format
	parts := strings.Fields(record)
	if len(parts) == 0 {
		return WALRecord{}, raft.Command{}, fmt.Errorf("empty WAL record")
	}
	switch strings.ToUpper(parts[0]) {
	case "PUT":
		if len(parts) < 3 {
			return WALRecord{}, raft.Command{}, fmt.Errorf("invalid PUT command: %q", record)
		}
		command := raft.Command{Type: raft.CommandPut, Key: parts[1], Value: strings.Join(parts[2:], " ")}
		return WALRecord{Command: command}, command, nil
	case "DELETE":
		if len(parts) != 2 {
			return WALRecord{}, raft.Command{}, fmt.Errorf("invalid DELETE command: %q", record)
		}
		command := raft.Command{Type: raft.CommandDelete, Key: parts[1]}
		return WALRecord{Command: command}, command, nil
	default:
		return WALRecord{}, raft.Command{}, fmt.Errorf("unknown WAL operation: %q", parts[0])
	}
}

func (s *KVStateMachine) validate() error {
	if s == nil {
		return fmt.Errorf("KV state machine is nil")
	}
	if s.store == nil {
		return ErrStoreUnavailable
	}
	if s.wal == nil {
		return ErrWALUnavailable
	}
	return nil
}
