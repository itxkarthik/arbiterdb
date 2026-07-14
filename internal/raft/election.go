package raft

import (
	"errors"
	"fmt"
)

var (
	ErrStaleTerm = errors.New("stale term")
	ErrInvalidStateTransition = errors.New("invalid Raft state transition")
)

func (n *Node) startElection() (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.startElectionLocked()
}

func (n *Node) startElectionLocked() (uint64, error) {
	if n.state == StateLeader {
		return n.currentTerm, fmt.Errorf(
			"%w: Leader cannot start election",
			ErrInvalidStateTransition,
		)
	}
	n.currentTerm++
	n.state = StateCandidate
	n.votedFor = n.id
	
	return n.currentTerm, nil
}

func (n *Node) becomeLeader() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.becomeLeaderLocked()
}

func (n *Node) becomeLeaderLocked() error {
	if n.state != StateCandidate {
		return fmt.Errorf(
			"%w: node in state %s cannot become leader",
			ErrInvalidStateTransition,
			n.state,
		)
	}
	n.state = StateLeader
	return nil
}


func (n *Node) becomeFollower(term uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.becomeFollowerLocked(term)
}

func (n *Node) becomeFollowerLocked(term uint64) error {
	if term < n.currentTerm {
		return fmt.Errorf(
			"%w: received term %d, current term is %d",
			ErrStaleTerm,
			term,
			n.currentTerm,
		)
	}
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
	}
	n.state = StateFollower
	return nil
}