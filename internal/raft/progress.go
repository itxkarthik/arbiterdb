package raft

import (
	"context"
	"fmt"
)

func (n *Node) notifyProgressLocked()  {
	if n.progressCh == nil {
		n.progressCh = make(chan struct{})
		return
	}
	close(n.progressCh)
	n.progressCh = make(chan struct{})
}

func (n *Node) waitForEntryApplied(ctx context.Context, index uint64, proposalTerm uint64) error {
	for {
		n.mu.RLock()

		if n.lastApplied >= index {
			n.mu.RUnlock()
			return nil
		}
		if n.applyErr != nil {
			err := n.applyErr
			n.mu.RUnlock()
			return fmt.Errorf("entry %d could not be applied: %w", index, err)
		}
		if n.state != StateLeader || n.currentTerm != proposalTerm {
			leaderID := n.leaderID
			n.mu.RUnlock()
			if leaderID != "" {
				return fmt.Errorf("%w: current leader is not %s", ErrNotLeader, leaderID)
			}
			return ErrNotLeader
		}
		progressCh := n.progressCh

		n.mu.RUnlock()

		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for entry %d to apply: %w", index, ctx.Err())
		case <-progressCh:
		}
	}
}