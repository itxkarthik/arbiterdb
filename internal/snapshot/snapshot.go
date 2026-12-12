// Package snapshot provides atomic file-backed storage for state-machine
// snapshots and their Raft boundary metadata.
package snapshot

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/itxkarthik/arbiterdb/internal/fsutil"
)

// Errors from loading a snapshot.
var (
	ErrNotFound = errors.New("snapshot not found")
	ErrCorrupt  = errors.New("snapshot data does not match its checksum")
)

// Metadata describes the last log entry a snapshot covers.
type Metadata struct {
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	// Checksum is the hex SHA-256 of Data. Snapshots written before it
	// existed have none and load unverified.
	Checksum string `json:"checksum,omitempty"`
}

// DataChecksum is the checksum stored in Metadata and sent with a streamed
// snapshot: the hex SHA-256 of data.
func DataChecksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Snapshot is a saved state-machine state with the membership it was taken in.
type Snapshot struct {
	Metadata           Metadata `json:"metadata"`
	Data               []byte   `json:"data"`
	LearnerRecords     []byte   `json:"learner_records,omitempty"`
	VoterConfiguration []byte   `json:"voter_configuration,omitempty"`
	Peers              []byte   `json:"peers,omitempty"`
}

// Store saves and loads the latest snapshot.
type Store interface {
	Save(Snapshot) error
	Load() (Snapshot, error)
}

// FileStore is a Store that keeps the snapshot in one file.
type FileStore struct {
	mu   sync.Mutex
	path string
}

// NewFileStore returns a FileStore in directory, creating it if needed.
func NewFileStore(directory string) (*FileStore, error) {
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return nil, err
	}
	return &FileStore{path: filepath.Join(directory, "snapshot.json")}, nil
}

// Save atomically replaces the stored snapshot.
func (s *FileStore) Save(snapshot Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot.Metadata.Checksum = DataChecksum(snapshot.Data)
	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("encode snapshot: %w", err)
	}
	return fsutil.WriteFileAtomic(s.path, data)
}

// Load returns the stored snapshot, ErrNotFound or ErrCorrupt.
func (s *FileStore) Load() (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return Snapshot{}, ErrNotFound
	}
	if err != nil {
		return Snapshot{}, fmt.Errorf("read snapshot: %w", err)
	}
	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return Snapshot{}, fmt.Errorf("decode snapshot: %w", err)
	}
	if snapshot.Metadata.Checksum != "" && snapshot.Metadata.Checksum != DataChecksum(snapshot.Data) {
		return Snapshot{}, fmt.Errorf("%w: %s", ErrCorrupt, s.path)
	}
	return snapshot, nil
}
