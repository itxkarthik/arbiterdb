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
	n.mu.Lock()

	if n.state != StateLeader {
		leaderID := n.leaderID
		n.mu.Unlock()

		if leaderID != "" {
			return LogEntry{}, fmt.Errorf("%w: current leader is %s", ErrNotLeader, leaderID)
		}
		return LogEntry{}, ErrNotLeader
	}

	entry, err := n.appendEntryLocked(command)
	if err != nil {
		n.mu.Unlock()
		return LogEntry{}, err
	}

	// This immediately commits in a single-node cluster.
	n.advanceCommitIndexLocked()

	committed := n.commitIndex >= entry.Index
	n.mu.Unlock()
	
	if !committed {
		n.replicateToAll(ctx)
		n.mu.RLock()

		committed = n.commitIndex >= entry.Index
		stillLeader := n.state == StateLeader

		n.mu.RUnlock()

		if !committed {
			if err := ctx.Err(); err != nil {
				return entry, fmt.Errorf("replication of entry %d stopped: %w", entry.Index, err)
			}
			if !stillLeader {
				return entry, ErrNotLeader
			}
			return entry, ErrNotCommitted
		}
	}

	if err := n.applyCommittedEntries(); err != nil {
		return entry, err
	}

	n.mu.RLock()
	applied := n.lastApplied >= entry.Index
	n.mu.RUnlock()
	
	if !applied {
		return entry, ErrNotApplied
	}
	return entry, nil
}