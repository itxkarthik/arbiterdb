// Package statemachine applies committed Raft commands to the KV store through
// a write-ahead log, with request-ID deduplication and snapshot support.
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
	ErrStoreUnavailable = errors.New("KV store is not configured")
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
	// appliedIndex is the highest Raft index reflected in store. Commands at or
	// below it are already covered by an installed snapshot or WAL replay.
	appliedIndex uint64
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

	if index != 0 && index <= s.appliedIndex {
		return nil
	}
	if command.RequestID != "" {
		if _, exists := s.appliedRequests[command.RequestID]; exists {
			s.advanceAppliedIndexLocked(index)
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
	s.advanceAppliedIndexLocked(index)
	return nil
}

func (s *KVStateMachine) advanceAppliedIndexLocked(index uint64) {
	s.appliedIndex = max(s.appliedIndex, index)
}

// AppliedIndex returns the highest Raft index reflected in the store.
func (s *KVStateMachine) AppliedIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appliedIndex
}

func (s *KVStateMachine) applyWithoutWAL(command raft.Command) error {
	switch command.Type {
	case raft.CommandNoop, raft.CommandAddLearner, raft.CommandBeginJointConfiguration, raft.CommandFinalizeConfiguration:
		// Raft applies membership and voter-configuration side effects after this WAL ACK.
		return nil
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
	state, err := decodeSnapshotState(data)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restoreSnapshotLocked(state)
}

// InstallSnapshot replaces the state-machine recovery base received from a
// Raft leader at index, its last included Raft index. Unlike local startup
// restore, it resets the old WAL because the snapshot becomes the new base.
// Later ApplyAt calls at or below index are ignored. A snapshot older than
// what is already applied is skipped so committed writes are not rolled back.
func (s *KVStateMachine) InstallSnapshot(index uint64, data []byte) error {
	if err := s.validate(); err != nil {
		return err
	}
	state, err := decodeSnapshotState(data)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.appliedIndex {
		// Entries applied while the install was in flight already reach past
		// the snapshot; restoring it would roll committed writes back.
		return nil
	}
	if err := s.restoreSnapshotLocked(state); err != nil {
		return err
	}
	if err := s.wal.Reset(); err != nil {
		return fmt.Errorf("reset state-machine WAL after snapshot installation: %w", err)
	}
	s.appliedIndex = index
	return nil
}

func decodeSnapshotState(data []byte) (snapshotState, error) {
	var state snapshotState
	if err := json.Unmarshal(data, &state); err != nil {
		return snapshotState{}, fmt.Errorf("decode state-machine snapshot: %w", err)
	}
	return state, nil
}

func (s *KVStateMachine) restoreSnapshotLocked(state snapshotState) error {
	if err := s.store.RestoreSnapshot(state.Data); err != nil {
		return err
	}
	s.appliedRequests = make(map[string]struct{}, len(state.AppliedRequests))
	for _, requestID := range state.AppliedRequests {
		s.appliedRequests[requestID] = struct{}{}
	}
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
	s.advanceAppliedIndexLocked(lastIncludedIndex)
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
		s.advanceAppliedIndexLocked(walRecord.Index)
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
