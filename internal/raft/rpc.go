package raft

import "context"

type RequestVoteRequest struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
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
