package raft

import (
	"context"
	"fmt"
)

func (n *Node) notifyProgressLocked() {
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
			// The entry may still commit under the next leader. Returning the
			// typed error lets the transport send leader-hint headers so the
			// client retries there with the same request ID (deduplicated).
			err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
			n.mu.RUnlock()
			return err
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
