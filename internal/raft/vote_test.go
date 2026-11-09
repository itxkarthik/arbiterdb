package raft

import "testing"

func TestHandleRequestVoteGrantsVote(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})

	response := node.HandleRequestVote(RequestVoteRequest{
		Term:         1,
		CandidateID:  "node2",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	if !response.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	if response.Term != 1 {
		t.Fatalf(
			"expected response term 1, got %d",
			response.Term,
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected current term 1, got %d",
			node.CurrentTerm(),
		)
	}

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.VotedFor() != "node2" {
		t.Fatalf(
			"expected vote for %q, got %q",
			"node2",
			node.VotedFor(),
		)
	}
}

func TestHandleRequestVoteRejectsStaleTerm(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	response := node.HandleRequestVote(RequestVoteRequest{
		Term:         1,
		CandidateID:  "node2",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	if response.VoteGranted {
		t.Fatal("expected stale-term vote request to be rejected")
	}

	if response.Term != 2 {
		t.Fatalf(
			"expected response term 2, got %d",
			response.Term,
		)
	}

	if node.CurrentTerm() != 2 {
		t.Fatalf(
			"expected current term to remain 2, got %d",
			node.CurrentTerm(),
		)
	}

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state to remain %q, got %q",
			StateCandidate,
			node.State(),
		)
	}

	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected vote to remain %q, got %q",
			"node1",
			node.VotedFor(),
		)
	}
}

func TestHandleRequestVoteRejectsSecondCandidateInSameTerm(
	t *testing.T,
) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})

	firstResponse := node.HandleRequestVote(RequestVoteRequest{
		Term:        1,
		CandidateID: "node2",
	})

	if !firstResponse.VoteGranted {
		t.Fatal("expected first vote to be granted")
	}

	secondResponse := node.HandleRequestVote(RequestVoteRequest{
		Term:        1,
		CandidateID: "node3",
	})

	if secondResponse.VoteGranted {
		t.Fatal("expected second candidate to be rejected")
	}

	if node.VotedFor() != "node2" {
		t.Fatalf(
			"expected existing vote for %q, got %q",
			"node2",
			node.VotedFor(),
		)
	}
}

func TestHandleRequestVoteAllowsSameCandidateAgain(
	t *testing.T,
) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})

	request := RequestVoteRequest{
		Term:        1,
		CandidateID: "node2",
	}

	firstResponse := node.HandleRequestVote(request)
	if !firstResponse.VoteGranted {
		t.Fatal("expected first request to be granted")
	}

	secondResponse := node.HandleRequestVote(request)
	if !secondResponse.VoteGranted {
		t.Fatal("expected repeated request to be granted")
	}

	if node.VotedFor() != "node2" {
		t.Fatalf(
			"expected vote for %q, got %q",
			"node2",
			node.VotedFor(),
		)
	}
}

func newNodeWithVoteTestLog(t *testing.T) *Node {
	t.Helper()

	node := newTestNode(t, "node1", []string{"node2", "node3"})

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "x",
		Value: "10",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "y",
		Value: "20",
	}); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeFollower(3); err != nil {
		t.Fatal(err)
	}

	return node
}

func TestRequestVoteLogFreshness(t *testing.T) {
	tests := []struct {
		name             string
		candidateIndex   uint64
		candidateLogTerm uint64
		wantVote         bool
	}{
		{
			name:             "newer log term",
			candidateIndex:   1,
			candidateLogTerm: 3,
			wantVote:         true,
		},
		{
			name:             "same term and same index",
			candidateIndex:   2,
			candidateLogTerm: 2,
			wantVote:         true,
		},
		{
			name:             "same term and longer log",
			candidateIndex:   3,
			candidateLogTerm: 2,
			wantVote:         true,
		},
		{
			name:             "same term and shorter log",
			candidateIndex:   1,
			candidateLogTerm: 2,
			wantVote:         false,
		},
		{
			name:             "older term but longer log",
			candidateIndex:   100,
			candidateLogTerm: 1,
			wantVote:         false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node := newNodeWithVoteTestLog(t)

			response := node.HandleRequestVote(
				RequestVoteRequest{
					Term:         3,
					CandidateID:  "node2",
					LastLogIndex: test.candidateIndex,
					LastLogTerm:  test.candidateLogTerm,
				},
			)

			if response.VoteGranted != test.wantVote {
				t.Fatalf(
					"expected VoteGranted=%t, got %t",
					test.wantVote,
					response.VoteGranted,
				)
			}
		})
	}
}

func TestHigherTermStaleLogStillUpdatesNodeTerm(
	t *testing.T,
) {
	node := newNodeWithVoteTestLog(t)

	response := node.HandleRequestVote(RequestVoteRequest{
		Term:         5,
		CandidateID:  "node2",
		LastLogIndex: 100,
		LastLogTerm:  1,
	})

	if response.VoteGranted {
		t.Fatal("expected candidate with stale log to be rejected")
	}

	if response.Term != 5 {
		t.Fatalf(
			"expected response term 5, got %d",
			response.Term,
		)
	}

	if node.CurrentTerm() != 5 {
		t.Fatalf(
			"expected node term 5, got %d",
			node.CurrentTerm(),
		)
	}

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.VotedFor() != "" {
		t.Fatalf(
			"expected vote to remain empty, got %q",
			node.VotedFor(),
		)
	}
}

func TestGrantedVoteSignalsElectionTimerReset(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})

	response := node.HandleRequestVote(RequestVoteRequest{
		Term:        1,
		CandidateID: "node2",
	})

	if !response.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	select {
	case <-node.electionResetCh:
	default:
		t.Fatal("expected election timer reset signal")
	}
}

func TestRejectedVoteDoesNotResetElectionTimer(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	response := node.HandleRequestVote(RequestVoteRequest{
		Term:        0,
		CandidateID: "node2",
	})

	if response.VoteGranted {
		t.Fatal("expected stale request to be rejected")
	}

	select {
	case <-node.electionResetCh:
		t.Fatal("rejected vote must not reset election timer")
	default:
	}
}
