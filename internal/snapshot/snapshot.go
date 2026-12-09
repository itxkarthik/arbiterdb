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
)

var (
	ErrNotFound = errors.New("snapshot not found")
	ErrCorrupt  = errors.New("snapshot data does not match its checksum")
)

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

type Snapshot struct {
	Metadata           Metadata `json:"metadata"`
	Data               []byte   `json:"data"`
	LearnerRecords     []byte   `json:"learner_records,omitempty"`
	VoterConfiguration []byte   `json:"voter_configuration,omitempty"`
	Peers              []byte   `json:"peers,omitempty"`
}

type Store interface {
	Save(Snapshot) error
	Load() (Snapshot, error)
}

type FileStore struct {
	mu   sync.Mutex
	path string
}

func NewFileStore(directory string) (*FileStore, error) {
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return nil, err
	}
	return &FileStore{path: filepath.Join(directory, "snapshot.json")}, nil
}

func (s *FileStore) Save(snapshot Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot.Metadata.Checksum = DataChecksum(snapshot.Data)
	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("encode snapshot: %w", err)
	}
	return writeAtomic(s.path, data)
}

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

func writeAtomic(path string, data []byte) error {
	temporary := path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
