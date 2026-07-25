package raft

import (
	"context"
	"time"
)

const (
	heartbeatInterval = 50 * time.Millisecond
	heartbeatRPCTimeout = 40 * time.Millisecond
)

func (n *Node) runHeartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.sendHeartbeats(ctx)
		}
	}
}

func (n *Node) sendHeartbeats(ctx context.Context) {
	n.mu.RLock()

	if n.state != StateLeader || n.appendEntriesTransport == nil {
		n.mu.RUnlock()
		return
	}

	request := AppendEntriesRequest{
		Term: n.currentTerm,
		LeaderID: n.id,
		PrevLogIndex: n.lastLogIndexLocked(),
		PrevLogTerm: n.lastLogTermLocked(),
		Entries: nil,
		LeaderCommit: n.commitIndex,
	}

	peers := append([]string(nil), n.peers...)
	transport := n.appendEntriesTransport

	n.mu.RUnlock()

	for _, peer := range peers {
		go n.sendHeartbeatToPeer(ctx, transport, peer, request)
	}
}

func (n *Node) sendHeartbeatToPeer(ctx context.Context, transport AppendEntriesTransport, peer string, request AppendEntriesRequest) {
	rpcCtx, cancel := context.WithTimeout(ctx, heartbeatRPCTimeout)
	defer cancel()

	response, err := transport.AppendEntries(rpcCtx, peer, request)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Another node knows about a newer term 
	if response.Term > n.currentTerm {
		_ = n.becomeFollowerLocked(response.Term)
	}
}