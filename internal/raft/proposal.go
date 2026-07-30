package raft

import (
	"context"
	"errors"
	"fmt"
)

var (
	ErrNotLeader     = errors.New("node is not the leader")
	ErrNotCommitted  = errors.New("entry was not committed")
	ErrNotApplied    = errors.New("entry was committed but not applied")
)

func (n *Node) Propose(ctx context.Context, command Command) (LogEntry, error) {
	if ctx == nil {
		return LogEntry{}, fmt.Errorf("proposal context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		return LogEntry{}, fmt.Errorf("proposal context error: %w", err)
	}
	
	n.mu.Lock()

	if n.state != StateLeader {
		leaderID := n.leaderID
		n.mu.Unlock()

		if leaderID != "" {
			return LogEntry{}, fmt.Errorf("%w: current leader is %s", ErrNotLeader, leaderID)
		}
		return LogEntry{}, ErrNotLeader
	}

	proposalTerm := n.currentTerm

	entry, err := n.appendEntryLocked(command)
	if err != nil {
		n.mu.Unlock()
		return LogEntry{}, err
	}

	// This immediately commits in a single-node cluster.
	n.advanceCommitIndexLocked()

	n.mu.Unlock()

	// Apply immediately if the proposal was committed in a single node clusrer
	if err := n.applyCommittedEntries(); err != nil {
		return entry, err
	}

	// Trigger replication immediately. Propose does not wait for every peer RPC directly.
	go n.replicateToAll(ctx)

	if err := n.waitForEntryApplied(ctx, entry.Index, proposalTerm); err != nil {
		return entry, err
	}
	
	return entry, nil
}