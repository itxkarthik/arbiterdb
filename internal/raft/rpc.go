package raft

import "context"

type RequestVoteRequest struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
}

type RequestVoteResponse struct {
	Term        uint64
	VoteGranted bool
}

type VoteTransport interface {
	RequestVote(ctx context.Context, peer string, request RequestVoteRequest) (RequestVoteResponse, error)
}

type AppendEntriesRequest struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

type AppendEntriesResponse struct {
	Term    uint64
	Success bool
	// On a log mismatch, ConflictTerm is the follower's term at PrevLogIndex
	// (0 if it has no entry there) and ConflictIndex is the first index of that
	// term, or where its log ends. Zero values mean no hint.
	ConflictIndex uint64
	ConflictTerm  uint64
}

type AppendEntriesTransport interface {
	AppendEntries(ctx context.Context, peer string, request AppendEntriesRequest) (AppendEntriesResponse, error)
}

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
type InstallSnapshotResponse struct{ Term uint64 }
type InstallSnapshotTransport interface {
	InstallSnapshot(context.Context, string, InstallSnapshotRequest) (InstallSnapshotResponse, error)
}
type RaftTransport interface {
	VoteTransport
	AppendEntriesTransport
	InstallSnapshotTransport
}
