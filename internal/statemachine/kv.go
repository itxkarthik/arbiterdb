// Package statemachine applies committed Raft commands to the KV store through
// a write-ahead log, with request-ID deduplication and snapshot support.
package statemachine

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

// Configuration errors.
var (
	ErrStoreUnavailable = errors.New("KV store is not configured")
	ErrWALUnavailable   = errors.New("WAL is not configured")
)

// WALRecord is one applied command as written to the WAL.
type WALRecord struct {
	Index   uint64       `json:"index"`
	Term    uint64       `json:"term"`
	Command raft.Command `json:"command"`
}

// requestDedupWindow is how many log entries a request ID stays deduplicated.
// It is measured in Raft index, not wall time, so every replica decides alike.
var requestDedupWindow uint64 = 100_000

type requestRecord struct {
	ID    string `json:"id"`
	Index uint64 `json:"index"`
}

type snapshotState struct {
	Data     []byte          `json:"data"`
	Requests []requestRecord `json:"requests,omitempty"`
	// AppliedRequests is the pre-window format, read only; its IDs are treated
	// as applied at the snapshot index.
	AppliedRequests []string `json:"applied_requests,omitempty"`
}

// KVStateMachine applies committed commands to a KV store and records them in
// a WAL so they survive a restart.
type KVStateMachine struct {
	mu              sync.Mutex
	store           *kv.Store
	wal             *wal.WAL
	appliedRequests map[string]uint64 // request ID -> index it was applied at
	nextPrune       uint64
	// appliedIndex is the highest Raft index reflected in store. Commands at or
	// below it are already covered by an installed snapshot or WAL replay.
	appliedIndex uint64
}

// NewKVStateMachine returns a state machine over store that logs to walLog.
func NewKVStateMachine(store *kv.Store, walLog *wal.WAL) *KVStateMachine {
	return &KVStateMachine{
		store:           store,
		wal:             walLog,
		appliedRequests: make(map[string]uint64),
	}
}

// Apply applies command without a log index.
func (s *KVStateMachine) Apply(command raft.Command) error {
	return s.ApplyAt(0, 0, command)
}

// ApplyAt applies the command committed at index. Indexes already applied and
// repeated request IDs are skipped.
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
	at := index
	if at == 0 {
		at = s.appliedIndex
	}
	if s.isDuplicateLocked(command.RequestID, at) {
		s.advanceAppliedIndexLocked(index)
		return nil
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
	s.recordRequestLocked(command.RequestID, at)
	s.advanceAppliedIndexLocked(index)
	return nil
}

// isDuplicateLocked reports whether id was applied within the window before at.
// Expired IDs count as new whether or not they were pruned yet, so pruning
// timing never changes a decision.
func (s *KVStateMachine) isDuplicateLocked(id string, at uint64) bool {
	applied, ok := s.appliedRequests[id]
	return id != "" && ok && at <= applied+requestDedupWindow
}

func (s *KVStateMachine) recordRequestLocked(id string, at uint64) {
	if id == "" {
		return
	}
	s.appliedRequests[id] = at
	if at < s.nextPrune {
		return
	}
	s.nextPrune = at + max(requestDedupWindow/10, 1)
	for requestID, applied := range s.appliedRequests {
		if applied+requestDedupWindow < at {
			delete(s.appliedRequests, requestID)
		}
	}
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
	case raft.CommandNoop, raft.CommandAddLearner, raft.CommandBeginJointConfiguration, raft.CommandFinalizeConfiguration, raft.CommandRemoveMember:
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

// Snapshot encodes the store, applied index and seen request IDs.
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
	// Sorted and filtered by index so replicas produce identical snapshots.
	requests := make([]requestRecord, 0, len(s.appliedRequests))
	for requestID, applied := range s.appliedRequests {
		if s.appliedIndex <= applied+requestDedupWindow {
			requests = append(requests, requestRecord{ID: requestID, Index: applied})
		}
	}
	slices.SortFunc(requests, func(a, b requestRecord) int { return strings.Compare(a.ID, b.ID) })
	return json.Marshal(snapshotState{Data: data, Requests: requests})
}

// RestoreSnapshot replaces the state with a Snapshot's contents.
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
	return s.restoreSnapshotLocked(state, 0) // RecoverAfter sets legacy IDs' index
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
	if err := s.restoreSnapshotLocked(state, index); err != nil {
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

// restoreSnapshotLocked loads state; legacy request IDs are recorded at index.
func (s *KVStateMachine) restoreSnapshotLocked(state snapshotState, index uint64) error {
	if err := s.store.RestoreSnapshot(state.Data); err != nil {
		return err
	}
	s.appliedRequests = make(map[string]uint64, len(state.Requests)+len(state.AppliedRequests))
	for _, requestID := range state.AppliedRequests {
		s.appliedRequests[requestID] = index
	}
	for _, request := range state.Requests {
		s.appliedRequests[request.ID] = request.Index
	}
	s.nextPrune = 0
	return nil
}

// CompactWAL drops WAL records covered by a durably saved snapshot at index,
// so the WAL and restart time stay bounded. Unindexed legacy records are
// dropped too: RecoverAfter cannot replay them after a snapshot anyway.
func (s *KVStateMachine) CompactWAL(index uint64) error {
	if err := s.validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	records, err := s.wal.Replay()
	if err != nil {
		return fmt.Errorf("read WAL for compaction: %w", err)
	}
	kept := records[:0]
	for i, record := range records {
		walRecord, _, err := decodeWALRecord(record)
		if err != nil {
			return fmt.Errorf("decode WAL record %d for compaction: %w", i, err)
		}
		if walRecord.Index > index {
			kept = append(kept, record)
		}
	}
	if len(kept) == len(records) {
		return nil
	}
	return s.wal.Rewrite(kept)
}

// Recover replays the whole WAL into the store.
func (s *KVStateMachine) Recover() error {
	return s.RecoverAfter(0)
}

// RecoverAfter replays the WAL records after lastIncludedIndex, the index the
// restored snapshot already covers.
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
	for requestID, applied := range s.appliedRequests {
		if applied == 0 { // legacy snapshot ID restored by RestoreSnapshot
			s.appliedRequests[requestID] = lastIncludedIndex
		}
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
		s.advanceAppliedIndexLocked(walRecord.Index)
		at := max(walRecord.Index, s.appliedIndex)
		if s.isDuplicateLocked(command.RequestID, at) {
			continue
		}
		if err := s.applyWithoutWAL(command); err != nil {
			return fmt.Errorf("apply WAL record %d: %w", index, err)
		}
		s.recordRequestLocked(command.RequestID, at)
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
