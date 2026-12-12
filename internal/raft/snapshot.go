package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// SnapshotRequest asks the state machine for its state at Index.
type SnapshotRequest struct {
	Index  uint64
	Term   uint64
	Result chan SnapshotResult
	// Persisted receives nil once the snapshot is durably saved, or an error.
	// It is buffered and always written, so the worker may wait on it and then
	// drop the state it no longer needs (for example its WAL prefix).
	Persisted chan error
}

var errSnapshotNotPersisted = errors.New("snapshot was not persisted")

// SnapshotResult is the state machine's answer to a SnapshotRequest.
type SnapshotResult struct {
	Data []byte
	Err  error
}

// Snapshot errors.
var (
	ErrSnapshotUnavailable              = errors.New("snapshot store is not configured")
	ErrSnapshotBeyondApplied            = errors.New("snapshot index exceeds last applied")
	ErrSnapshotAlreadyCreated           = errors.New("snapshot index is already compacted")
	ErrSnapshotIndexMissing             = errors.New("snapshot index does not exist")
	ErrSnapshotWorkerUnavailable        = errors.New("snapshot worker is not configured")
	ErrSnapshotConfigurationUnavailable = errors.New("voter configuration is newer than the requested snapshot index")
	ErrInvalidSnapshotConfiguration     = errors.New("snapshot contains an invalid voter configuration")
)

// CreateSnapshotFromStateMachine asks the state machine for its state at index
// and saves it as a snapshot, compacting the log up to index.
func (n *Node) CreateSnapshotFromStateMachine(index uint64) error {
	n.snapshotGate.Lock()
	defer n.snapshotGate.Unlock()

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
	ctx := n.runContext
	n.mu.RUnlock()
	if ctx == nil {
		ctx = context.Background()
	}
	if !ok {
		return ErrSnapshotIndexMissing
	}

	resultCh := make(chan SnapshotResult, 1)
	persisted := make(chan error, 1)
	select {
	case requestCh <- SnapshotRequest{Index: index, Term: entry.Term, Result: resultCh, Persisted: persisted}:
	case <-ctx.Done():
		return ctx.Err()
	}
	saveErr := errSnapshotNotPersisted
	defer func() { persisted <- saveErr }()
	var result SnapshotResult
	select {
	case result = <-resultCh:
	case <-ctx.Done():
		return ctx.Err()
	}
	if result.Err != nil {
		return result.Err
	}
	saveErr = n.createSnapshot(index, result.Data)
	return saveErr
}

// CreateSnapshot persists data representing state through index, then removes
// the represented log prefix. data must be produced by the state machine at
// exactly index; callers must not compact before that entry is applied.
func (n *Node) CreateSnapshot(index uint64, data []byte) error {
	n.snapshotGate.Lock()
	defer n.snapshotGate.Unlock()
	return n.createSnapshot(index, data)
}

func (n *Node) createSnapshot(index uint64, data []byte) error {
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

	if n.committedVoterConfiguration.Index > index {
		return ErrSnapshotConfigurationUnavailable
	}
	learnerRecords, err := n.learnerSnapshotLocked(index)
	if err != nil {
		return err
	}
	voterConfiguration, err := json.Marshal(n.committedVoterConfiguration)
	if err != nil {
		return fmt.Errorf("encode snapshot voter configuration: %w", err)
	}
	peers, err := json.Marshal(n.peers)
	if err != nil {
		return fmt.Errorf("encode snapshot peers: %w", err)
	}
	saved := snapshot.Snapshot{
		Metadata:           snapshot.Metadata{LastIncludedIndex: index, LastIncludedTerm: entry.Term},
		Data:               append([]byte(nil), data...),
		LearnerRecords:     learnerRecords,
		VoterConfiguration: voterConfiguration,
		Peers:              peers,
	}
	if err := n.snapshotStore.Save(saved); err != nil {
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
	n.logEventLocked("snapshot_created", "last_included_index", index, "last_included_term", entry.Term, "bytes", len(data))
	return nil
}

func decodeSnapshotVoterConfiguration(data []byte, snapshotIndex uint64) (*VoterConfiguration, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var configuration VoterConfiguration
	if err := json.Unmarshal(data, &configuration); err != nil {
		return nil, fmt.Errorf("%w: decode: %v", ErrInvalidSnapshotConfiguration, err)
	}
	if err := configuration.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidSnapshotConfiguration, err)
	}
	if configuration.Index > snapshotIndex {
		return nil, fmt.Errorf("%w: config index %d exceeds snapshot index %d", ErrInvalidSnapshotConfiguration, configuration.Index, snapshotIndex)
	}
	return &configuration, nil
}

func (n *Node) restoreVoterConfigurationLocked(configuration VoterConfiguration) error {
	if err := configuration.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSnapshotConfiguration, err)
	}
	for _, id := range append(append([]string(nil), configuration.OldVoters...), configuration.NewVoters...) {
		if id != n.id && n.peerAddresses[id] == "" {
			return fmt.Errorf("%w: voter %q has no peer address", ErrInvalidSnapshotConfiguration, id)
		}
	}

	membership := n.membershipLocked()
	membership.Configuration = configuration.Clone()
	if !configuration.Joint {
		membership.SelfRole = MemberLearner
		if configurationContains(configuration, n.id) {
			membership.SelfRole = MemberVoter
		}
		for i := range membership.Peers {
			membership.Peers[i].Role = MemberLearner
			if configurationContains(configuration, membership.Peers[i].ID) {
				membership.Peers[i].Role = MemberVoter
			}
		}
	}
	if storage, ok := n.storage.(membershipStorage); ok {
		if err := storage.SaveMembership(membership); err != nil {
			return fmt.Errorf("persist snapshot voter configuration: %w", err)
		}
	}

	n.committedVoterConfiguration = configuration.Clone()
	n.voterConfiguration = configuration.Clone()
	n.selfRole = membership.SelfRole
	for _, peer := range membership.Peers {
		n.peerRoles[peer.ID] = peer.Role
	}
	return nil
}

// RestoreSnapshotVoterConfiguration restores the committed voter set represented
// by a snapshot before election or replication loops are started. Older snapshots
// without this field retain the configuration loaded from durable membership.
func (n *Node) RestoreSnapshotVoterConfiguration(data []byte, snapshotIndex uint64) error {
	configuration, err := decodeSnapshotVoterConfiguration(data, snapshotIndex)
	if err != nil || configuration == nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	persisted := n.committedVoterConfiguration
	if persisted.Index > configuration.Index {
		// The local membership file may contain a configuration applied after
		// this snapshot boundary; that newer committed record is authoritative.
		return n.recomputeVoterConfigurationLocked()
	}
	if persisted.Index == configuration.Index &&
		(persisted.Joint != configuration.Joint ||
			!sameVoterSet(persisted.OldVoters, configuration.OldVoters) ||
			!sameVoterSet(persisted.NewVoters, configuration.NewVoters)) {
		return fmt.Errorf("%w: persisted membership disagrees at configuration index %d", ErrInvalidSnapshotConfiguration, configuration.Index)
	}
	if err := n.restoreVoterConfigurationLocked(*configuration); err != nil {
		return err
	}
	return n.recomputeVoterConfigurationLocked()
}
