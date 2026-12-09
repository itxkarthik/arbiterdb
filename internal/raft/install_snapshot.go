package raft

import (
	"context"
	"fmt"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// SnapshotApplyMsg asks the state-machine worker to replace its complete state
// with a received snapshot. It shares the worker with normal ApplyMsg handling
// so restore cannot race with an applied command.
type SnapshotApplyMsg struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
	Result            chan error
}

// HandleInstallSnapshot replaces this node's state with a leader's snapshot.
// ctx bounds only the hand-off to the state-machine worker; once the worker
// has the snapshot, the handler waits for its result unless the node stops.
func (n *Node) HandleInstallSnapshot(ctx context.Context, req InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	n.snapshotGate.Lock()
	defer n.snapshotGate.Unlock()

	n.mu.Lock()
	if req.Term < n.currentTerm {
		response := InstallSnapshotResponse{Term: n.currentTerm}
		n.mu.Unlock()
		return response, nil
	}

	if req.LastIncludedIndex <= n.lastIncludedIndex || req.LastIncludedIndex <= n.lastApplied {
		if req.Term > n.currentTerm {
			if err := n.becomeFollowerLocked(req.Term); err != nil {
				response := InstallSnapshotResponse{Term: n.currentTerm}
				n.mu.Unlock()
				return response, err
			}
		}
		n.state = StateFollower
		n.noteLeaderContactLocked(req.LeaderID)
		response := InstallSnapshotResponse{Term: n.currentTerm}
		n.mu.Unlock()
		return response, nil
	}

	if req.Term > n.currentTerm {
		if err := n.becomeFollowerLocked(req.Term); err != nil {
			response := InstallSnapshotResponse{Term: n.currentTerm}
			n.mu.Unlock()
			return response, err
		}
	}
	if _, err := decodeLearnerRecords(req.LearnerRecords, req.LastIncludedIndex); err != nil {
		response := InstallSnapshotResponse{Term: n.currentTerm}
		n.mu.Unlock()
		return response, err
	}
	voterConfiguration, err := decodeSnapshotVoterConfiguration(req.VoterConfiguration, req.LastIncludedIndex)
	if err != nil {
		response := InstallSnapshotResponse{Term: n.currentTerm}
		n.mu.Unlock()
		return response, err
	}
	if n.snapshotStore == nil {
		response := InstallSnapshotResponse{Term: n.currentTerm}
		n.mu.Unlock()
		return response, ErrSnapshotUnavailable
	}
	if n.snapshotApplyCh == nil {
		response := InstallSnapshotResponse{Term: n.currentTerm}
		n.mu.Unlock()
		return response, ErrSnapshotWorkerUnavailable
	}

	// A valid current-term snapshot also establishes the sender as leader.
	// Do this before the potentially slow persistence and restore work so this
	// node no longer campaigns while it is processing that leader's snapshot.
	n.state = StateFollower
	n.noteLeaderContactLocked(req.LeaderID)

	store := n.snapshotStore
	applyCh := n.snapshotApplyCh
	requestTerm := req.Term
	data := append([]byte(nil), req.Data...)
	voterConfigurationData := append([]byte(nil), req.VoterConfiguration...)
	n.mu.Unlock()

	// Persist the complete state before replacing the local log prefix. A crash
	// before this succeeds leaves the existing log and state intact.
	if err := store.Save(snapshot.Snapshot{
		Metadata: snapshot.Metadata{
			LastIncludedIndex: req.LastIncludedIndex,
			LastIncludedTerm:  req.LastIncludedTerm,
		},
		Data:               data,
		LearnerRecords:     append([]byte(nil), req.LearnerRecords...),
		VoterConfiguration: voterConfigurationData,
		Peers:              append([]byte(nil), req.Peers...),
	}); err != nil {
		return InstallSnapshotResponse{Term: n.CurrentTerm()}, fmt.Errorf("save installed snapshot: %w", err)
	}

	result := make(chan error, 1)
	select {
	case applyCh <- SnapshotApplyMsg{
		LastIncludedIndex: req.LastIncludedIndex,
		LastIncludedTerm:  req.LastIncludedTerm,
		Data:              append([]byte(nil), data...),
		Result:            result,
	}:
	case <-ctx.Done():
		return InstallSnapshotResponse{Term: n.CurrentTerm()}, ctx.Err()
	case <-n.done:
		return InstallSnapshotResponse{Term: n.CurrentTerm()}, ErrNodeStopped
	}
	select {
	case err := <-result:
		if err != nil {
			return InstallSnapshotResponse{Term: n.CurrentTerm()}, fmt.Errorf("restore installed snapshot: %w", err)
		}
	case <-n.done:
		return InstallSnapshotResponse{Term: n.CurrentTerm()}, ErrNodeStopped
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	// The state machine now reflects the snapshot, so Raft's metadata must
	// follow even if the term moved on meanwhile: a snapshot is committed state
	// and stays valid across terms. Only the role change depends on the term.
	if req.LastIncludedIndex <= n.lastIncludedIndex {
		return InstallSnapshotResponse{Term: n.currentTerm}, nil
	}

	if err := n.restoreLearnersLocked(req.LearnerRecords, req.LastIncludedIndex); err != nil {
		return InstallSnapshotResponse{Term: n.currentTerm}, err
	}
	if voterConfiguration != nil {
		if err := n.restoreVoterConfigurationLocked(*voterConfiguration); err != nil {
			return InstallSnapshotResponse{Term: n.currentTerm}, err
		}
	}
	if err := n.restorePeersLocked(req.Peers); err != nil {
		return InstallSnapshotResponse{Term: n.currentTerm}, err
	}
	remaining := n.remainingAfterSnapshotLocked(req.LastIncludedIndex, req.LastIncludedTerm)
	if err := n.persistLogEntriesLocked(remaining); err != nil {
		return InstallSnapshotResponse{Term: n.currentTerm}, fmt.Errorf("persist log after installed snapshot: %w", err)
	}
	if boundaryStorage, ok := n.storage.(snapshotBoundaryStorage); ok {
		if err := boundaryStorage.SaveSnapshotBoundary(req.LastIncludedIndex, req.LastIncludedTerm); err != nil {
			return InstallSnapshotResponse{Term: n.currentTerm}, fmt.Errorf("persist installed snapshot boundary: %w", err)
		}
	}
	if progressStorage, ok := n.storage.(appliedIndexStorage); ok {
		if err := progressStorage.SaveAppliedIndex(max(n.lastApplied, req.LastIncludedIndex)); err != nil {
			return InstallSnapshotResponse{Term: n.currentTerm}, fmt.Errorf("persist installed snapshot applied index: %w", err)
		}
	}

	n.log = remaining
	n.lastIncludedIndex = req.LastIncludedIndex
	n.lastIncludedTerm = req.LastIncludedTerm
	if n.commitIndex < req.LastIncludedIndex {
		n.commitIndex = req.LastIncludedIndex
	}
	if n.lastApplied < req.LastIncludedIndex {
		n.lastApplied = req.LastIncludedIndex
	}
	if err := n.recomputeVoterConfigurationLocked(); err != nil {
		return InstallSnapshotResponse{Term: n.currentTerm}, fmt.Errorf("recompute voter configuration after snapshot: %w", err)
	}
	if n.currentTerm == requestTerm {
		n.state = StateFollower
		n.noteLeaderContactLocked(req.LeaderID)
	}
	n.metrics.snapshotsInstalled.Add(1)
	n.metrics.snapshotBytesInstalled.Add(uint64(len(data)))
	n.logEventLocked("snapshot_installed", "leader=%s last_included_index=%d last_included_term=%d bytes=%d", req.LeaderID, req.LastIncludedIndex, req.LastIncludedTerm, len(data))
	n.notifyProgressLocked()
	return InstallSnapshotResponse{Term: n.currentTerm}, nil
}

// remainingAfterSnapshotLocked preserves the suffix only when its boundary is
// exactly the snapshot boundary. Otherwise that suffix may conflict with the
// leader and must be discarded.
func (n *Node) remainingAfterSnapshotLocked(index, term uint64) []LogEntry {
	localTerm, exists := n.termAtIndexLocked(index)
	if !exists || localTerm != term || index >= n.lastLogIndexLocked() {
		return nil
	}

	start := index - n.lastIncludedIndex
	return append([]LogEntry(nil), n.log[start:]...)
}
