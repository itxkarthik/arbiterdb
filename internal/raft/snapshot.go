package raft

import (
	"context"
	"errors"
	"fmt"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

type SnapshotRequest struct {
	Index  uint64
	Term   uint64
	Result chan SnapshotResult
}

type SnapshotResult struct {
	Data []byte
	Err  error
}

func (n *Node) runSnapshotLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case index := <-n.snapshotTriggerCh:
			// Snapshotting is an optimization. CreateSnapshot leaves the log
			// intact on failure, so consensus can continue and a later trigger
			// can retry the work.
			_ = n.CreateSnapshotFromStateMachine(index)
		}
	}
}

var (
	ErrSnapshotUnavailable       = errors.New("snapshot store is not configured")
	ErrSnapshotBeyondApplied     = errors.New("snapshot index exceeds last applied")
	ErrSnapshotAlreadyCreated    = errors.New("snapshot index is already compacted")
	ErrSnapshotIndexMissing      = errors.New("snapshot index does not exist")
	ErrSnapshotWorkerUnavailable = errors.New("snapshot worker is not configured")
)

func (n *Node) CreateSnapshotFromStateMachine(index uint64) error {
	n.mu.RLock()
	if n.snapshotRequestCh == nil {
		n.mu.RUnlock()
		return ErrSnapshotWorkerUnavailable
	}
	if index > n.lastApplied {
		n.mu.RUnlock()
		return ErrSnapshotBeyondApplied
	}
	entry, ok := n.entryAtIndexLocked(index)
	requestCh := n.snapshotRequestCh
	n.mu.RUnlock()
	if !ok {
		return ErrSnapshotIndexMissing
	}

	resultCh := make(chan SnapshotResult, 1)
	requestCh <- SnapshotRequest{Index: index, Term: entry.Term, Result: resultCh}
	result := <-resultCh
	if result.Err != nil {
		return result.Err
	}
	return n.CreateSnapshot(index, result.Data)
}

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

	learnerRecords, err := n.learnerSnapshotLocked(index)
	if err != nil {
		return err
	}
	if err := n.snapshotStore.Save(snapshot.Snapshot{
		Metadata:       snapshot.Metadata{LastIncludedIndex: index, LastIncludedTerm: entry.Term},
		Data:           append([]byte(nil), data...),
		LearnerRecords: learnerRecords,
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
	n.metrics.snapshotsCreated.Add(1)
	n.logEventLocked("snapshot_created", "last_included_index=%d last_included_term=%d bytes=%d", index, entry.Term, len(data))
	return nil
}
