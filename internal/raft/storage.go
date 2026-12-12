package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/itxkarthik/arbiterdb/internal/fsutil"
	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// Storage errors.
var (
	ErrStorageUnavailable = errors.New("raft storage is not configured")
	ErrMembershipNotFound = errors.New("raft membership not found")
)

// Storage persists a node's term, vote and log.
type Storage interface {
	SaveState(currentTerm uint64, votedFor string) error
	SaveLog(entries []LogEntry) error
	LoadState() (currentTerm uint64, votedFor string, err error)
	LoadLog() ([]LogEntry, error)
}

// appendLogStorage is an optional fast path used for normal Raft log growth.
// SaveLog remains the replacement operation for truncation and compaction.
type appendLogStorage interface {
	AppendLog(entries []LogEntry) error
}

type membershipStorage interface {
	SaveMembership(Membership) error
	LoadMembership() (Membership, error)
}

// FileStorage is a Storage that keeps each part in its own file in a directory.
type FileStorage struct {
	mu             sync.Mutex
	statePath      string
	logPath        string
	membershipPath string
	// logFile is the append handle for logPath, kept open so an append costs
	// one write and one fsync. Replacing the file drops it (closeLogLocked).
	logFile *os.File
}

// NewFileStorage returns a FileStorage in directory, creating it if needed.
func NewFileStorage(directory string) (*FileStorage, error) {
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return nil, err
	}
	return &FileStorage{
		statePath:      filepath.Join(directory, "raft-state.json"),
		logPath:        filepath.Join(directory, "raft-log.json"),
		membershipPath: filepath.Join(directory, "raft-membership.json"),
	}, nil
}

type persistentState struct {
	CurrentTerm       uint64 `json:"current_term"`
	VotedFor          string `json:"voted_for"`
	LastApplied       uint64 `json:"last_applied"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
}

type appliedIndexStorage interface {
	SaveAppliedIndex(index uint64) error
	LoadAppliedIndex() (uint64, error)
}

type snapshotBoundaryStorage interface {
	SaveSnapshotBoundary(index uint64, term uint64) error
	LoadSnapshotBoundary() (index uint64, term uint64, err error)
}

// SaveMembership persists membership.
func (s *FileStorage) SaveMembership(membership Membership) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := json.Marshal(membership)
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(s.membershipPath, data)
}

// LoadMembership returns the saved membership, or ErrMembershipNotFound.
func (s *FileStorage) LoadMembership() (Membership, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.membershipPath)
	if errors.Is(err, os.ErrNotExist) {
		return Membership{}, ErrMembershipNotFound
	}
	if err != nil {
		return Membership{}, err
	}
	var membership Membership
	if err := json.Unmarshal(data, &membership); err == nil {
		if membership.Peers != nil || membership.SelfRole != "" {
			membership.SelfRole = normalizeMemberRole(membership.SelfRole)
			return membership, nil
		}
		// An empty object would read as a lone voter, which could elect itself.
		// A legacy single-node file is null and stays valid below.
		if bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
			return Membership{}, fmt.Errorf("membership file has no self_role or peers")
		}
	}

	// Compatibility with the initial peer-directory array format.
	var peers []Peer
	if err := json.Unmarshal(data, &peers); err != nil {
		return Membership{}, err
	}
	return Membership{SelfRole: MemberVoter, Peers: peers}, nil
}

// SaveState persists the current term and vote.
func (s *FileStorage) SaveState(currentTerm uint64, votedFor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	state, err := s.loadPersistentStateLocked()
	if err != nil {
		return err
	}
	state.CurrentTerm = currentTerm
	state.VotedFor = votedFor
	return s.savePersistentStateLocked(state)
}

// LoadState returns the saved term and vote, or zero values if none.
func (s *FileStorage) LoadState() (currentTerm uint64, votedFor string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	state, err := s.loadPersistentStateLocked()
	if err != nil {
		return 0, "", err
	}
	return state.CurrentTerm, state.VotedFor, nil
}

// SaveAppliedIndex persists the highest applied index.
func (s *FileStorage) SaveAppliedIndex(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	state, err := s.loadPersistentStateLocked()
	if err != nil {
		return err
	}
	state.LastApplied = index
	return s.savePersistentStateLocked(state)
}

// SaveSnapshotBoundary persists the index and term of the last snapshot.
func (s *FileStorage) SaveSnapshotBoundary(index uint64, term uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, err := s.loadPersistentStateLocked()
	if err != nil {
		return err
	}
	state.LastIncludedIndex = index
	state.LastIncludedTerm = term
	return s.savePersistentStateLocked(state)
}

// LoadSnapshotBoundary returns the saved snapshot index and term.
func (s *FileStorage) LoadSnapshotBoundary() (uint64, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, err := s.loadPersistentStateLocked()
	if err != nil {
		return 0, 0, err
	}
	return state.LastIncludedIndex, state.LastIncludedTerm, nil
}

// ReconcileSnapshot makes the snapshot file authoritative after a crash between
// snapshot persistence, log compaction, and boundary persistence. Call it before
// constructing a Node so SetStorage sees a contiguous post-snapshot log.
func (s *FileStorage) ReconcileSnapshot(metadata snapshot.Metadata) error {
	if metadata.LastIncludedIndex == 0 {
		return nil
	}
	boundary, boundaryTerm, err := s.LoadSnapshotBoundary()
	if err != nil {
		return err
	}
	if metadata.LastIncludedIndex < boundary {
		return errors.New("snapshot is older than the persisted Raft boundary")
	}
	if metadata.LastIncludedIndex == boundary && metadata.LastIncludedTerm != boundaryTerm {
		return errors.New("snapshot term conflicts with the persisted Raft boundary")
	}
	entries, err := s.LoadLog()
	if err != nil {
		return err
	}
	remaining := make([]LogEntry, 0, len(entries))
	for _, entry := range entries {
		// A different term at the snapshot index means the local suffix is
		// from another history; drop it as remainingAfterSnapshotLocked does.
		if entry.Index == metadata.LastIncludedIndex && entry.Term != metadata.LastIncludedTerm {
			remaining = remaining[:0]
			break
		}
		if entry.Index > metadata.LastIncludedIndex {
			remaining = append(remaining, entry)
		}
	}
	if err := validateLogEntriesFrom(remaining, metadata.LastIncludedIndex); err != nil {
		return err
	}
	if err := s.SaveLog(remaining); err != nil {
		return fmt.Errorf("compact log to snapshot boundary: %w", err)
	}
	if err := s.SaveSnapshotBoundary(metadata.LastIncludedIndex, metadata.LastIncludedTerm); err != nil {
		return fmt.Errorf("persist snapshot boundary: %w", err)
	}
	lastApplied, err := s.LoadAppliedIndex()
	if err != nil {
		return err
	}
	if lastApplied < metadata.LastIncludedIndex {
		if err := s.SaveAppliedIndex(metadata.LastIncludedIndex); err != nil {
			return fmt.Errorf("advance applied index to snapshot boundary: %w", err)
		}
	}
	return nil
}

// LoadAppliedIndex returns the saved applied index, or 0 if none.
func (s *FileStorage) LoadAppliedIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	state, err := s.loadPersistentStateLocked()
	if err != nil {
		return 0, err
	}
	return state.LastApplied, nil
}

func (s *FileStorage) loadPersistentStateLocked() (persistentState, error) {
	data, err := os.ReadFile(s.statePath)
	if errors.Is(err, os.ErrNotExist) {
		return persistentState{}, nil
	}
	if err != nil {
		return persistentState{}, err
	}

	var state persistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return persistentState{}, err
	}
	return state, nil
}

func (s *FileStorage) savePersistentStateLocked(state persistentState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(s.statePath, data)
}

// SaveLog replaces the saved log with entries.
func (s *FileStorage) SaveLog(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := encodeLogLines(entries)
	if err != nil {
		return err
	}
	s.closeLogLocked()
	return fsutil.WriteFileAtomic(s.logPath, data)
}

// Close releases the log append handle; a later append reopens the file.
func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.logFile == nil {
		return nil
	}
	err := s.logFile.Close()
	s.logFile = nil
	return err
}

func (s *FileStorage) closeLogLocked() {
	if s.logFile != nil {
		_ = s.logFile.Close()
		s.logFile = nil
	}
}

// AppendLog durably appends a batch using one write and one fsync. The log is
// JSON Lines so appending does not require decoding or rewriting older entries.
func (s *FileStorage) AppendLog(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	data, err := encodeLogLines(entries)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.logFile == nil {
		// NewFileStorage created the directory.
		file, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		s.logFile = file
	}
	written, writeErr := s.logFile.Write(data)
	if writeErr == nil && written != len(data) {
		writeErr = errors.New("short Raft log write")
	}
	if writeErr == nil {
		writeErr = s.logFile.Sync()
	}
	if writeErr != nil {
		s.closeLogLocked()
		return writeErr
	}
	return nil
}

// LoadLog returns the saved log entries.
func (s *FileStorage) LoadLog() ([]LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(s.logPath)
	if errors.Is(err, os.ErrNotExist) {
		return []LogEntry{}, nil
	}
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return []LogEntry{}, nil
	}

	// Migrate the original JSON-array format to append-friendly JSON Lines on
	// load. Existing data directories therefore remain compatible.
	if trimmed[0] == '[' {
		return s.migrateLegacyLogLocked(trimmed)
	}

	// A crash can interrupt AppendLog mid-write. Complete records end in '\n'
	// and are fsynced before acknowledgement, so a final line without one was
	// never acknowledged. Truncate it on disk so later appends stay contiguous.
	if end := bytes.LastIndexByte(data, '\n'); end != len(data)-1 {
		data = data[:end+1]
		s.closeLogLocked()
		if err := fsutil.WriteFileAtomic(s.logPath, data); err != nil {
			return nil, fmt.Errorf("truncate torn Raft log tail: %w", err)
		}
		trimmed = bytes.TrimSpace(data)
		if len(trimmed) == 0 {
			return []LogEntry{}, nil
		}
	}

	lines := bytes.Split(trimmed, []byte{'\n'})
	entries := make([]LogEntry, 0, len(lines))
	for _, line := range lines {
		if len(bytes.TrimSpace(line)) == 0 {
			continue // a blank line would otherwise break every later load
		}
		var entry LogEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// migrateLegacyLogLocked rewrites a JSON-array log as JSON Lines.
func (s *FileStorage) migrateLegacyLogLocked(data []byte) ([]LogEntry, error) {
	var entries []LogEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, err
	}
	migrated, err := encodeLogLines(entries)
	if err != nil {
		return nil, err
	}
	s.closeLogLocked()
	if err := fsutil.WriteFileAtomic(s.logPath, migrated); err != nil {
		return nil, err
	}
	return entries, nil
}

func encodeLogLines(entries []LogEntry) ([]byte, error) {
	var buffer bytes.Buffer
	for _, entry := range entries {
		data, err := json.Marshal(entry)
		if err != nil {
			return nil, err
		}
		buffer.Write(data)
		buffer.WriteByte('\n')
	}
	return buffer.Bytes(), nil
}

func (n *Node) persistStateLocked(currentTerm uint64, votedFor string) error {
	if n.storage == nil {
		return nil
	}
	return n.storage.SaveState(currentTerm, votedFor)
}

func (n *Node) persistLogEntriesLocked(entries []LogEntry) error {
	if n.storage == nil {
		return nil
	}
	return n.storage.SaveLog(append([]LogEntry(nil), entries...))
}

func (n *Node) persistAppendedLogEntriesLocked(entries []LogEntry) error {
	if n.storage == nil || len(entries) == 0 {
		return nil
	}
	if appender, ok := n.storage.(appendLogStorage); ok {
		return appender.AppendLog(append([]LogEntry(nil), entries...))
	}
	combined := make([]LogEntry, 0, len(n.log)+len(entries))
	combined = append(combined, n.log...)
	combined = append(combined, entries...)
	return n.storage.SaveLog(combined)
}

// SetStorage loads the node's state from storage and persists to it from now
// on.
func (n *Node) SetStorage(storage Storage) error {
	if storage == nil {
		return ErrStorageUnavailable
	}
	currentTerm, votedFor, err := storage.LoadState()
	if err != nil {
		return err
	}
	logEntries, err := storage.LoadLog()
	if err != nil {
		return err
	}
	var lastIncludedIndex, lastIncludedTerm uint64
	if boundaryStorage, ok := storage.(snapshotBoundaryStorage); ok {
		lastIncludedIndex, lastIncludedTerm, err = boundaryStorage.LoadSnapshotBoundary()
		if err != nil {
			return err
		}
	}
	if err := validateLogEntriesFrom(logEntries, lastIncludedIndex); err != nil {
		return err
	}

	var lastApplied uint64
	if progressStorage, ok := storage.(appliedIndexStorage); ok {
		lastApplied, err = progressStorage.LoadAppliedIndex()
		if err != nil {
			return err
		}
		if lastApplied < lastIncludedIndex || lastApplied > lastIncludedIndex+uint64(len(logEntries)) {
			return errors.New("persisted last applied index is outside the Raft log")
		}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	n.storage = storage
	n.currentTerm = currentTerm
	n.votedFor = votedFor
	n.log = append([]LogEntry(nil), logEntries...)
	n.lastIncludedIndex = lastIncludedIndex
	n.lastIncludedTerm = lastIncludedTerm
	n.lastApplied = lastApplied
	n.commitIndex = lastApplied
	return nil
}

func validateLogEntriesFrom(entries []LogEntry, baseIndex uint64) error {
	for i, entry := range entries {
		if entry.Index != baseIndex+uint64(i+1) {
			return errors.New("persisted Raft log has non-contiguous indexes")
		}
		if err := entry.Command.Validate(); err != nil {
			return err
		}
	}
	return nil
}
