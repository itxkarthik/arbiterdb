package raft

import (
	"context"
	"errors"
)

// ErrLeaderNotReady means this leader has not yet committed an entry of its own
// term, so its commit index may still lag what earlier leaders acknowledged.
var ErrLeaderNotReady = errors.New("leader has not committed an entry in its term yet")

// LinearizableRead returns once a read of the state machine reflects every
// write acknowledged before the call (Raft ReadIndex). It records the commit
// index, confirms with a quorum of voters that this node is still leader, then
// waits until that index is applied. It returns the read index.
func (n *Node) LinearizableRead(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.state != StateLeader {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
		n.mu.Unlock()
		return 0, err
	}
	if commitTerm, _ := n.termAtIndexLocked(n.commitIndex); commitTerm != n.currentTerm {
		n.mu.Unlock()
		return 0, ErrLeaderNotReady
	}
	readIndex, term := n.commitIndex, n.currentTerm
	n.readRound++
	round := n.readRound
	n.mu.Unlock()

	n.signalReplicationAll()
	if err := n.waitForReadQuorum(ctx, round, term); err != nil {
		return 0, err
	}
	return readIndex, n.waitForEntryApplied(ctx, readIndex, term)
}

// waitForReadQuorum waits until a quorum of voters answered an AppendEntries
// sent in term after read round began, which proves no newer leader existed
// when the read index was recorded.
func (n *Node) waitForReadQuorum(ctx context.Context, round, term uint64) error {
	for {
		n.mu.RLock()
		if n.state != StateLeader || n.currentTerm != term {
			err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
			n.mu.RUnlock()
			return err
		}
		acknowledged := map[string]bool{n.id: true}
		for peer, acked := range n.readAck {
			if acked >= round {
				acknowledged[peer] = true
			}
		}
		if n.voterConfiguration.HasQuorum(acknowledged) {
			n.mu.RUnlock()
			return nil
		}
		progressCh := n.progressCh
		n.mu.RUnlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-progressCh:
		}
	}
}

// currentReadRound is the newest read round. A request built after reading it
// was sent after that read began.
func (n *Node) currentReadRound() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.readRound
}

// recordReadAck notes that peer answered, in term, a request sent during round.
func (n *Node) recordReadAck(peer string, term, round uint64, responseTerm uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != StateLeader || n.currentTerm != term || responseTerm != term || n.readAck[peer] >= round {
		return
	}
	n.readAck[peer] = round
	n.notifyProgressLocked()
}
