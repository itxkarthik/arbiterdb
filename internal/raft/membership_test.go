package raft

import (
	"errors"
	"testing"
)

func TestLearnerCannotStartElectionOrGrantVote(t *testing.T) {
	node, err := NewNodeWithRaftTransportMembership(
		"learner1",
		MemberLearner,
		[]Peer{{ID: "node1", Address: "node1", Role: MemberVoter}},
		&memoryStorage{},
		nil,
		make(chan ApplyMsg, 1),
		make(chan AppliedMsg, 1),
	)
	if err != nil {
		t.Fatal(err)
	}
	if node.IsVoter() {
		t.Fatal("learner reports itself as a voter")
	}
	if _, err := node.startElection(); !errors.Is(err, ErrInvalidStateTransition) {
		t.Fatalf("learner election error = %v", err)
	}

	response := node.HandleRequestVote(RequestVoteRequest{
		Term:         2,
		CandidateID:  "node1",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if response.VoteGranted || response.Term != 2 || node.CurrentTerm() != 2 {
		t.Fatalf("learner vote response = %+v, term=%d", response, node.CurrentTerm())
	}
}

func TestLearnerReplicatesButDoesNotCountTowardQuorum(t *testing.T) {
	node, err := NewNodeWithRaftTransportMembership(
		"node1",
		MemberVoter,
		[]Peer{
			{ID: "node2", Address: "node2", Role: MemberVoter},
			{ID: "learner3", Address: "learner3", Role: MemberLearner},
		},
		&memoryStorage{},
		nil,
		make(chan ApplyMsg, 1),
		make(chan AppliedMsg, 1),
	)
	if err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	node.currentTerm = 1
	node.state = StateCandidate
	if err := node.becomeLeaderLocked(); err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	entry, err := node.appendEntryLocked(Command{Type: CommandPut, Key: "x", Value: "1"})
	if err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	node.matchIndex["learner3"] = entry.Index
	node.advanceCommitIndexLocked()
	if node.commitIndex != 0 {
		node.mu.Unlock()
		t.Fatalf("learner acknowledgement committed index %d", node.commitIndex)
	}
	node.matchIndex["node2"] = entry.Index
	node.advanceCommitIndexLocked()
	commitIndex := node.commitIndex
	node.mu.Unlock()
	if commitIndex != entry.Index {
		t.Fatalf("voter acknowledgement did not commit index %d", entry.Index)
	}
}

func TestLearnerAcceptsAppendEntries(t *testing.T) {
	node, err := NewNodeWithRaftTransportMembership(
		"learner1",
		MemberLearner,
		[]Peer{{ID: "node1", Address: "node1", Role: MemberVoter}},
		&memoryStorage{},
		nil,
		make(chan ApplyMsg, 1),
		make(chan AppliedMsg, 1),
	)
	if err != nil {
		t.Fatal(err)
	}
	response := node.HandleAppendEntries(AppendEntriesRequest{
		Term:         1,
		LeaderID:     "node1",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []LogEntry{{
			Index:   1,
			Term:    1,
			Command: Command{Type: CommandPut, Key: "replicated", Value: "yes"},
		}},
		LeaderCommit: 1,
	})
	if !response.Success || node.CommitIndex() != 1 {
		t.Fatalf("learner append response = %+v, commit=%d", response, node.CommitIndex())
	}
	if entries := node.LogEntries(); len(entries) != 1 || entries[0].Index != 1 {
		t.Fatalf("learner log = %+v", entries)
	}
}
