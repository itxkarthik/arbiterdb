package raft

import (
	"errors"
	"testing"
)

func TestStartElection(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})

	term, err := node.startElection()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if term != 1 {
		t.Fatalf("expected returned term 1, got %d", term)
	}

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state %q, got %q",
			StateCandidate,
			node.State(),
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected current term 1, got %d",
			node.CurrentTerm(),
		)
	}

	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected vote for %q, got %q",
			"node1",
			node.VotedFor(),
		)
	}
}

func TestCandidateStartsNewElection(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	firstTerm, err := node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	secondTerm, err := node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	if firstTerm != 1 {
		t.Fatalf("expected first term 1, got %d", firstTerm)
	}

	if secondTerm != 2 {
		t.Fatalf("expected second term 2, got %d", secondTerm)
	}

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state %q, got %q",
			StateCandidate,
			node.State(),
		)
	}

	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected vote for %q, got %q",
			"node1",
			node.VotedFor(),
		)
	}
}

func TestCandidateBecomesLeader(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	_, err := node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if node.State() != StateLeader {
		t.Fatalf(
			"expected state %q, got %q",
			StateLeader,
			node.State(),
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected current term 1, got %d",
			node.CurrentTerm(),
		)
	}

	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected vote for %q, got %q",
			"node1",
			node.VotedFor(),
		)
	}
}

func TestFollowerCannotBecomeLeader(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	err := node.becomeLeader()
	if err == nil {
		t.Fatal("expected invalid transition error")
	}

	if !errors.Is(err, ErrInvalidStateTransition) {
		t.Fatalf(
			"expected ErrInvalidStateTransition, got %v",
			err,
		)
	}

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state to remain %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.CurrentTerm() != 0 {
		t.Fatalf(
			"expected current term to remain 0, got %d",
			node.CurrentTerm(),
		)
	}
}

func TestLeaderBecomesFollowerOnHigherTerm(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	_, err := node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeFollower(5); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.CurrentTerm() != 5 {
		t.Fatalf(
			"expected current term 5, got %d",
			node.CurrentTerm(),
		)
	}

	if node.VotedFor() != "" {
		t.Fatalf(
			"expected vote to be cleared, got %q",
			node.VotedFor(),
		)
	}
}

func TestCandidateBecomesFollowerInSameTerm(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	term, err := node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	if err := node.becomeFollower(term); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected current term 1, got %d",
			node.CurrentTerm(),
		)
	}

	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected same-term vote to remain %q, got %q",
			"node1",
			node.VotedFor(),
		)
	}
}

func TestBecomeFollowerRejectsStaleTerm(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	_, err := node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	_, err = node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	err = node.becomeFollower(1)
	if err == nil {
		t.Fatal("expected stale-term error")
	}

	if !errors.Is(err, ErrStaleTerm) {
		t.Fatalf("expected ErrStaleTerm, got %v", err)
	}

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state to remain %q, got %q",
			StateCandidate,
			node.State(),
		)
	}

	if node.CurrentTerm() != 2 {
		t.Fatalf(
			"expected current term to remain 2, got %d",
			node.CurrentTerm(),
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

func TestLeaderCannotStartElection(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	_, err := node.startElection()
	if err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	termBefore := node.CurrentTerm()

	_, err = node.startElection()
	if err == nil {
		t.Fatal("expected leader election-start error")
	}

	if !errors.Is(err, ErrInvalidStateTransition) {
		t.Fatalf(
			"expected ErrInvalidStateTransition, got %v",
			err,
		)
	}

	if node.State() != StateLeader {
		t.Fatalf(
			"expected state to remain %q, got %q",
			StateLeader,
			node.State(),
		)
	}

	if node.CurrentTerm() != termBefore {
		t.Fatalf(
			"expected term to remain %d, got %d",
			termBefore,
			node.CurrentTerm(),
		)
	}
}
