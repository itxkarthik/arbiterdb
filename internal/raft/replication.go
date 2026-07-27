package raft

import (
	"context"
	"sync"
)

func (n *Node) replicateToAll(ctx context.Context) {
	n.mu.RLock()

	if n.state != StateLeader || n.appendEntriesTransport == nil {
		n.mu.RUnlock()
		return
	}

	peers := append([]string(nil), n.peers...)
	n.mu.RUnlock()

	var wg sync.WaitGroup

	for _, peer := range peers {
		peer := peer
		wg.Go(func() {
			n.replicateToPeer(ctx, peer)
		})
	}
	wg.Wait()
}

func (n *Node) replicateToPeer(ctx context.Context, peer string) {
	peerLock := n.replicationLockForPeer(peer)
	if peerLock == nil {
		return
	}

	peerLock.Lock()
	defer peerLock.Unlock()

	for {
		if ctx.Err() != nil {
			return
		}
		req, transport, term, ok := n.buildAppendEntriesRequest(peer)
		if !ok {
			return
		}
		rpcCtx, cancel := context.WithTimeout(ctx, heartbeatRPCTimeout)
		resp, err := transport.AppendEntries(rpcCtx, peer, req)
		cancel()

		if err != nil {
			return
		}
		stop := n.processAppendEntriesResponse(peer, term, req, resp)
		if stop {
			_ = n.applyCommittedEntries()
			return
		}
	}
}

func (n *Node) replicationLockForPeer(peer string) *sync.Mutex {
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
		Term: term,
		LeaderID: n.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm: prevLogTerm,
		Entries: entries,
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

	if resp.Success {
		matchedIndex := req.PrevLogIndex + uint64(len(req.Entries))
		if matchedIndex > n.matchIndex[peer] {
			n.matchIndex[peer] = matchedIndex
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitIndexLocked()

		return true
	}
	currentNextIndex := n.nextIndex[peer]

	if currentNextIndex == 0 {
		currentNextIndex = req.PrevLogIndex + 1
	}
	if currentNextIndex > 1 {
		n.nextIndex[peer] = currentNextIndex - 1
		return false
	}
	return true
}