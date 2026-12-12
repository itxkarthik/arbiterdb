package raft

import (
	"context"
	"errors"
	"fmt"
)

// Proposal errors.
var (
	ErrNotLeader    = errors.New("node is not the leader")
	ErrNotCommitted = errors.New("entry was not committed")
	ErrNotApplied   = errors.New("entry was committed but not applied")
)

// NotLeaderError is returned to a client that contacted a non-leader. It
// matches ErrNotLeader with errors.Is.
type NotLeaderError struct {
	LeaderID      string
	LeaderAddress string
}

// Error describes the leader to retry against, if known.
func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return "node is not the leader; leader unknown"
	}
	if e.LeaderAddress == "" {
		return fmt.Sprintf("node is not the leader; leader=%s", e.LeaderID)
	}
	return fmt.Sprintf("node is not the leader; leader=%s address=%s", e.LeaderID, e.LeaderAddress)
}

// Unwrap returns ErrNotLeader.
func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }

// Propose appends command to the leader's log and waits until it is committed
// and applied.
func (n *Node) Propose(ctx context.Context, command Command) (LogEntry, error) {
	n.metrics.proposals.Add(1)
	if ctx == nil {
		n.metrics.proposalFailures.Add(1)
		return LogEntry{}, fmt.Errorf("proposal context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		n.metrics.proposalFailures.Add(1)
		return LogEntry{}, fmt.Errorf("proposal context error: %w", err)
	}

	n.mu.Lock()

	if n.state != StateLeader {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
		n.mu.Unlock()
		n.metrics.proposalFailures.Add(1)
		return LogEntry{}, err
	}

	if command.Type == CommandAddLearner {
		if err := n.checkLearnerProposalLocked(Peer{ID: command.Key, Address: command.Value, Role: MemberLearner}); err != nil {
			n.mu.Unlock()
			n.metrics.proposalFailures.Add(1)
			return LogEntry{}, err
		}
	}
	proposalTerm := n.currentTerm

	entry, err := n.appendEntryLocked(command)
	if err != nil {
		n.mu.Unlock()
		n.metrics.proposalFailures.Add(1)
		return LogEntry{}, err
	}
	n.logEventLocked("proposal_appended", "index", entry.Index, "command", command.Type.String())

	// This immediately commits in a single-node cluster.
	n.advanceCommitIndexLocked()

	n.mu.Unlock()

	// Not tied to ctx: the client's context ends with this RPC, and cancelling
	// the round with it would stall delivery to followers.
	n.signalReplicationAll()

	if err := n.waitForEntryApplied(ctx, entry.Index, proposalTerm); err != nil {
		n.metrics.proposalFailures.Add(1)
		return entry, err
	}

	return entry, nil
}
