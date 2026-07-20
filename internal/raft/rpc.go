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
