package raft

import "sync/atomic"

type nodeMetrics struct {
	electionsStarted       atomic.Uint64
	leaderChanges          atomic.Uint64
	proposals              atomic.Uint64
	proposalFailures       atomic.Uint64
	appendEntriesReceived  atomic.Uint64
	replicationRPCFailures atomic.Uint64
	snapshotsCreated       atomic.Uint64
	snapshotFailures       atomic.Uint64
	checkQuorumStepDowns   atomic.Uint64
	snapshotsInstalled     atomic.Uint64
	snapshotBytesInstalled atomic.Uint64
}

// MetricsSnapshot is a point-in-time, race-safe view of one node's operational
// Raft metrics. Term, role, and indexes are gauges; the remaining fields are
// monotonic counters for the lifetime of the process.
type MetricsSnapshot struct {
	NodeID                 string
	State                  State
	CurrentTerm            uint64
	CommitIndex            uint64
	LastApplied            uint64
	LastLogIndex           uint64
	LastIncludedIndex      uint64
	ElectionsStarted       uint64
	LeaderChanges          uint64
	Proposals              uint64
	ProposalFailures       uint64
	AppendEntriesReceived  uint64
	ReplicationRPCFailures uint64
	SnapshotsCreated       uint64
	SnapshotFailures       uint64
	CheckQuorumStepDowns   uint64
	SnapshotsInstalled     uint64
	SnapshotBytesInstalled uint64
}

// Metrics returns the node's counters and current state.
func (n *Node) Metrics() MetricsSnapshot {
	n.mu.RLock()
	metrics := MetricsSnapshot{
		NodeID:            n.id,
		State:             n.state,
		CurrentTerm:       n.currentTerm,
		CommitIndex:       n.commitIndex,
		LastApplied:       n.lastApplied,
		LastLogIndex:      n.lastLogIndexLocked(),
		LastIncludedIndex: n.lastIncludedIndex,
	}
	n.mu.RUnlock()

	metrics.ElectionsStarted = n.metrics.electionsStarted.Load()
	metrics.LeaderChanges = n.metrics.leaderChanges.Load()
	metrics.Proposals = n.metrics.proposals.Load()
	metrics.ProposalFailures = n.metrics.proposalFailures.Load()
	metrics.AppendEntriesReceived = n.metrics.appendEntriesReceived.Load()
	metrics.ReplicationRPCFailures = n.metrics.replicationRPCFailures.Load()
	metrics.SnapshotsCreated = n.metrics.snapshotsCreated.Load()
	metrics.SnapshotFailures = n.metrics.snapshotFailures.Load()
	metrics.CheckQuorumStepDowns = n.metrics.checkQuorumStepDowns.Load()
	metrics.SnapshotsInstalled = n.metrics.snapshotsInstalled.Load()
	metrics.SnapshotBytesInstalled = n.metrics.snapshotBytesInstalled.Load()
	return metrics
}
