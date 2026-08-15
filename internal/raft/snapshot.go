package raft

import (
	"errors"
	"fmt"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

var (
	ErrSnapshotUnavailable    = errors.New("snapshot store is not configured")
	ErrSnapshotBeyondApplied  = errors.New("snapshot index exceeds last applied")
	ErrSnapshotAlreadyCreated = errors.New("snapshot index is already compacted")
	ErrSnapshotIndexMissing   = errors.New("snapshot index does not exist")
)

// CreateSnapshot persists data representing state through index, then removes
// the represented log prefix. data must be produced by the state machine at
// exactly index; callers must not compact before that entry is applied.
func (n *Node) CreateSnapshot(index uint64, data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.snapshotStore == nil {
		return ErrSnapshotUnavailable
	}
	if index > n.lastApplied {
		return ErrSnapshotBeyondApplied
	}
	if index <= n.lastIncludedIndex {
		return ErrSnapshotAlreadyCreated
	}
	entry, ok := n.entryAtIndexLocked(index)
	if !ok {
		return ErrSnapshotIndexMissing
	}

	if err := n.snapshotStore.Save(snapshot.Snapshot{
		Metadata: snapshot.Metadata{LastIncludedIndex: index, LastIncludedTerm: entry.Term},
		Data:     append([]byte(nil), data...),
	}); err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}

	cut := int(index - n.lastIncludedIndex)
	remaining := append([]LogEntry(nil), n.log[cut:]...)
	if err := n.persistLogEntriesLocked(remaining); err != nil {
		return fmt.Errorf("persist compacted log: %w", err)
	}
	if boundaryStorage, ok := n.storage.(snapshotBoundaryStorage); ok {
		if err := boundaryStorage.SaveSnapshotBoundary(index, entry.Term); err != nil {
			return fmt.Errorf("persist snapshot boundary: %w", err)
		}
	}

	n.log = remaining
	n.lastIncludedIndex = index
	n.lastIncludedTerm = entry.Term
	return nil
}
