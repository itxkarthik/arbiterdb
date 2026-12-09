package raft

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// peerReplicator serializes replication rounds to one peer. Callers that find a
// round in progress set pending and return; the round's owner runs again, so
// slow peers never collect a queue of blocked goroutines.
type peerReplicator struct {
	sync.Mutex
	pending atomic.Bool
}

// signalReplicationAll requests a round to every peer without blocking.
func (n *Node) signalReplicationAll() {
	n.mu.RLock()
	if n.state != StateLeader || n.appendEntriesTransport == nil {
		n.mu.RUnlock()
		return
	}
	peers := append([]string(nil), n.peers...)
	n.mu.RUnlock()
	for _, peer := range peers {
		go n.signalReplication(peer)
	}
}

// signalReplication runs a round to peer now if none is running, otherwise
// leaves it to the running round's owner. The outer loop re-checks pending
// after unlocking so a signal that raced with Unlock is not lost. Rounds use
// the node's context: the owner may run a round on another caller's behalf, so
// no caller's context may cancel it.
func (n *Node) signalReplication(peer string) {
	replicator := n.replicationLockForPeer(peer)
	if replicator == nil {
		return
	}
	replicator.pending.Store(true)
	for replicator.pending.Load() && replicator.TryLock() {
		for replicator.pending.Swap(false) {
			n.replicateRound(n.backgroundContext(), peer)
		}
		replicator.Unlock()
	}
}

// replicateToPeer runs one round to peer, waiting for any round in progress.
func (n *Node) replicateToPeer(ctx context.Context, peer string) {
	replicator := n.replicationLockForPeer(peer)
	if replicator == nil {
		return
	}
	replicator.Lock()
	defer replicator.Unlock()
	n.replicateRound(ctx, peer)
}

// replicateRound sends entries or a snapshot until peer is caught up or an RPC
// fails. The caller holds the peer's replicator lock.
func (n *Node) replicateRound(ctx context.Context, peer string) {
	peerAddress := n.peerAddress(peer)
	if peerAddress == "" {
		return
	}
	for {
		if ctx.Err() != nil {
			return
		}
		if snapshotReq, snapshotTransport, term, ok := n.buildInstallSnapshotRequest(peer); ok {
			// Allow one more second per MiB, so a large snapshot can finish.
			rpcCtx, cancel := context.WithTimeout(ctx, snapshotRPCTimeout+time.Duration(len(snapshotReq.Data)>>20)*time.Second)
			stopHeartbeats := n.heartbeatDuringSnapshot(rpcCtx, peer, peerAddress, term)
			response, err := snapshotTransport.InstallSnapshot(rpcCtx, peerAddress, snapshotReq)
			stopHeartbeats()
			cancel()
			if err != nil {
				n.recordReplicationFailure(peer, "install_snapshot", err)
				return
			}
			if n.processInstallSnapshotResponse(peer, term, snapshotReq.LastIncludedIndex, response) {
				return
			}
			continue
		}
		readRound := n.currentReadRound()
		req, transport, term, ok := n.buildAppendEntriesRequest(peer)
		if !ok {
			return
		}
		rpcCtx, cancel := context.WithTimeout(ctx, heartbeatRPCTimeout)
		resp, err := transport.AppendEntries(rpcCtx, peerAddress, req)
		cancel()

		if err != nil {
			n.recordReplicationFailure(peer, "append_entries", err)
			return
		}
		if readRound > 0 {
			n.recordReadAck(peer, term, readRound, resp.Term)
		}
		stop := n.processAppendEntriesResponse(peer, term, req, resp)
		if stop {
			return
		}
	}
}

// heartbeatDuringSnapshot keeps sending empty AppendEntries to peer while a
// snapshot transfer holds its replicator. Without them CheckQuorum would not
// hear from the peer for the whole transfer and could depose a leader that
// still reaches a majority. PrevLogIndex 0 and LeaderCommit 0 match any log
// and change nothing on the follower.
func (n *Node) heartbeatDuringSnapshot(ctx context.Context, peer, address string, term uint64) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			n.mu.RLock()
			transport := n.appendEntriesTransport
			leading := n.state == StateLeader && n.currentTerm == term
			n.mu.RUnlock()
			if !leading || transport == nil {
				return
			}
			rpcCtx, rpcCancel := context.WithTimeout(ctx, heartbeatRPCTimeout)
			response, err := transport.AppendEntries(rpcCtx, address, AppendEntriesRequest{Term: term, LeaderID: n.id})
			rpcCancel()
			if err != nil {
				continue
			}
			n.mu.Lock()
			if response.Term > n.currentTerm {
				_ = n.becomeFollowerLocked(response.Term)
			} else if n.state == StateLeader && n.currentTerm == term && response.Term == term {
				n.recordPeerContactLocked(peer)
			}
			n.mu.Unlock()
		}
	}()
	return cancel
}

func (n *Node) recordReplicationFailure(peer, operation string, err error) {
	n.metrics.replicationRPCFailures.Add(1)

	// Heartbeats retry frequently during a peer outage. Keep the counter exact,
	// but emit at most one structured failure log per peer/operation each second.
	key := operation + ":" + peer
	n.mu.Lock()
	now := time.Now()
	if previous := n.replicationFailureLog[key]; !previous.IsZero() && now.Sub(previous) < time.Second {
		n.mu.Unlock()
		return
	}
	n.replicationFailureLog[key] = now
	n.logEventLocked("replication_rpc_failed", "peer=%s operation=%s error=%q", peer, operation, err)
	n.mu.Unlock()
}

func (n *Node) buildInstallSnapshotRequest(peer string) (InstallSnapshotRequest, InstallSnapshotTransport, uint64, bool) {
	n.mu.RLock()
	if n.state != StateLeader || n.snapshotStore == nil || n.nextIndex[peer] > n.lastIncludedIndex {
		n.mu.RUnlock()
		return InstallSnapshotRequest{}, nil, 0, false
	}
	transport, ok := n.appendEntriesTransport.(InstallSnapshotTransport)
	if !ok || transport == nil {
		n.mu.RUnlock()
		return InstallSnapshotRequest{}, nil, 0, false
	}
	term := n.currentTerm
	leaderID := n.id
	store := n.snapshotStore
	index, snapshotTerm := n.lastIncludedIndex, n.lastIncludedTerm
	n.mu.RUnlock()

	saved, err := store.Load()
	if err != nil || saved.Metadata.LastIncludedIndex != index || saved.Metadata.LastIncludedTerm != snapshotTerm {
		return InstallSnapshotRequest{}, nil, 0, false
	}
	// The transport only reads these slices, so they are passed without a copy.
	return InstallSnapshotRequest{
		Term:               term,
		LeaderID:           leaderID,
		LastIncludedIndex:  index,
		LastIncludedTerm:   snapshotTerm,
		Data:               saved.Data,
		LearnerRecords:     saved.LearnerRecords,
		VoterConfiguration: saved.VoterConfiguration,
		Peers:              saved.Peers,
	}, transport, term, true
}

func (n *Node) processInstallSnapshotResponse(peer string, requestTerm, snapshotIndex uint64, response InstallSnapshotResponse) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if response.Term > n.currentTerm {
		_ = n.becomeFollowerLocked(response.Term)
		return true
	}
	if n.state != StateLeader || n.currentTerm != requestTerm {
		return true
	}
	n.recordPeerContactLocked(peer)
	ackTerm, acknowledged := n.replicationAckTerm[peer]
	progressChanged := !acknowledged || ackTerm != requestTerm || n.matchIndex[peer] < snapshotIndex
	if n.matchIndex[peer] < snapshotIndex {
		n.matchIndex[peer] = snapshotIndex
	}
	if n.nextIndex[peer] < snapshotIndex+1 {
		n.nextIndex[peer] = snapshotIndex + 1
	}
	n.replicationAckTerm[peer] = requestTerm
	if progressChanged {
		n.notifyProgressLocked()
	}
	return false
}

func (n *Node) replicationLockForPeer(peer string) *peerReplicator {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.replicationLocks[peer]
}

func (n *Node) buildAppendEntriesRequest(peer string) (AppendEntriesRequest, AppendEntriesTransport, uint64, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.state != StateLeader || n.appendEntriesTransport == nil {
		return AppendEntriesRequest{}, nil, 0, false
	}

	term := n.currentTerm
	lastLogIndex := n.lastLogIndexLocked()

	nextIndex := n.nextIndex[peer]

	if nextIndex == 0 || nextIndex > lastLogIndex+1 {
		nextIndex = lastLogIndex + 1
	}
	if nextIndex <= n.lastIncludedIndex {
		return AppendEntriesRequest{}, nil, 0, false
	}

	prevLogIndex := nextIndex - 1
	prevLogTerm, exists := n.termAtIndexLocked(prevLogIndex)

	if !exists {
		return AppendEntriesRequest{}, nil, 0, false
	}

	entries, exists := n.entriesFromIndexLocked(nextIndex)
	if !exists {
		return AppendEntriesRequest{}, nil, 0, false
	}

	return AppendEntriesRequest{
		Term:         term,
		LeaderID:     n.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}, n.appendEntriesTransport, term, true
}

func (n *Node) processAppendEntriesResponse(peer string, requestTerm uint64, req AppendEntriesRequest, resp AppendEntriesResponse) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if resp.Term > n.currentTerm {
		_ = n.becomeFollowerLocked(resp.Term)
		return true
	}

	if n.state != StateLeader || n.currentTerm != requestTerm {
		return true
	}
	n.recordPeerContactLocked(peer)

	if resp.Success {
		matchedIndex := req.PrevLogIndex + uint64(len(req.Entries))
		ackTerm, acknowledged := n.replicationAckTerm[peer]
		progressChanged := !acknowledged || ackTerm != requestTerm || n.matchIndex[peer] < matchedIndex
		if matchedIndex > n.matchIndex[peer] {
			n.matchIndex[peer] = matchedIndex
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.replicationAckTerm[peer] = requestTerm
		n.advanceCommitIndexLocked()
		if progressChanged {
			n.notifyProgressLocked()
		}
		// Keep sending batches until the follower has the whole log.
		return n.nextIndex[peer] > n.lastLogIndexLocked()
	}
	currentNextIndex := n.nextIndex[peer]

	if currentNextIndex == 0 {
		currentNextIndex = req.PrevLogIndex + 1
	}
	next := uint64(0)
	switch {
	case resp.ConflictTerm != 0:
		next = resp.ConflictIndex
		if last, ok := n.lastIndexOfTermLocked(resp.ConflictTerm); ok {
			next = last + 1
		}
	case resp.ConflictIndex != 0:
		next = resp.ConflictIndex
	}
	if next == 0 || next == currentNextIndex || next > n.lastLogIndexLocked()+1 {
		// No usable hint (or an older follower): step back one entry.
		if currentNextIndex <= 1 {
			return true
		}
		next = currentNextIndex - 1
	}
	n.nextIndex[peer] = next
	return false
}

// lastIndexOfTermLocked finds the leader's last log entry with term.
func (n *Node) lastIndexOfTermLocked(term uint64) (uint64, bool) {
	for i := len(n.log) - 1; i >= 0; i-- {
		if n.log[i].Term == term {
			return n.log[i].Index, true
		}
		if n.log[i].Term < term {
			break
		}
	}
	return 0, false
}
