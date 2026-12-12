package raft

import "context"

// RequestVoteRequest is a candidate's request for a vote, or a pre-vote probe.
type RequestVoteRequest struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
}

// RequestVoteResponse answers a RequestVoteRequest.
type RequestVoteResponse struct {
	Term        uint64
	VoteGranted bool
}

// VoteTransport sends RequestVote RPCs to peers.
type VoteTransport interface {
	RequestVote(ctx context.Context, peer string, request RequestVoteRequest) (RequestVoteResponse, error)
}

// AppendEntriesRequest carries log entries, or none as a heartbeat.
type AppendEntriesRequest struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesResponse answers an AppendEntriesRequest.
type AppendEntriesResponse struct {
	Term    uint64
	Success bool
	// On a log mismatch, ConflictTerm is the follower's term at PrevLogIndex
	// (0 if it has no entry there) and ConflictIndex is the first index of that
	// term, or where its log ends. Zero values mean no hint.
	ConflictIndex uint64
	ConflictTerm  uint64
}

// AppendEntriesTransport sends AppendEntries RPCs to peers.
type AppendEntriesTransport interface {
	AppendEntries(ctx context.Context, peer string, request AppendEntriesRequest) (AppendEntriesResponse, error)
}

// InstallSnapshotRequest sends a follower the leader's snapshot.
type InstallSnapshotRequest struct {
	Term               uint64
	LeaderID           string
	LastIncludedIndex  uint64
	LastIncludedTerm   uint64
	Data               []byte
	LearnerRecords     []byte
	VoterConfiguration []byte
	// Peers is the JSON list of peer IDs at the snapshot, so a member removed
	// before it is dropped by a node that never sees the removal entry.
	Peers []byte
}

// InstallSnapshotResponse answers an InstallSnapshotRequest.
type InstallSnapshotResponse struct{ Term uint64 }

// InstallSnapshotTransport sends InstallSnapshot RPCs to peers.
type InstallSnapshotTransport interface {
	InstallSnapshot(context.Context, string, InstallSnapshotRequest) (InstallSnapshotResponse, error)
}

// RaftTransport sends every Raft RPC.
type RaftTransport interface {
	VoteTransport
	AppendEntriesTransport
	InstallSnapshotTransport
}
