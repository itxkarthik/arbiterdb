package raft

import (
	"context"
	"time"
)

const (
	heartbeatInterval   = 50 * time.Millisecond
	heartbeatRPCTimeout = 40 * time.Millisecond
	// snapshotRPCTimeout covers transfer, fsync, decode and WAL reset on the
	// follower; the heartbeat timeout is far too short for a real snapshot.
	snapshotRPCTimeout = 10 * time.Second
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

	peers := append([]string(nil), n.peers...)

	n.mu.RUnlock()

	for _, peer := range peers {
		go n.replicateToPeer(ctx, peer)
	}
}
