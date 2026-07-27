package raft

func (n *Node) HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()

	resp := n.handleAppendEntriesLocked(req)

	shouldApply := resp.Success && n.lastApplied < n.commitIndex

	n.mu.Unlock()

	if shouldApply {
		_ = n.applyCommittedEntries()
	}

	return resp
}

func (n *Node) handleAppendEntriesLocked(req AppendEntriesRequest) AppendEntriesResponse {
	resp := AppendEntriesResponse{
		Term: n.currentTerm,
	}

	// Messages from an older leader are stale
	if req.Term < n.currentTerm {
		return resp
	}

	// A higher term makes our current role and term stale
	if req.Term > n.currentTerm {
		if err := n.becomeFollowerLocked(req.Term); err != nil {
			return resp
		}
	}

	resp.Term = n.currentTerm

	if req.LeaderID == "" {
		return resp
	}

	// A candidate or leader receiving valid AppendEntries from current term must become a follower
	if n.state != StateFollower {
		if err := n.becomeFollowerLocked(req.Term); err != nil {
			return resp
		}
	}

	// Update leaderID
	n.leaderID = req.LeaderID

	// The leader is alive even if the follower's log does not currently match, so reset the election timer
	n.resetElectionTimer()

	if !n.matchesPreviousLogLocked(req.PrevLogIndex, req.PrevLogTerm) {
		return resp
	}

	if !entriesAreContiguous(req.PrevLogIndex, req.Entries) {
		return resp
	}

	for _, entry := range req.Entries {
		if err := entry.Command.Validate(); err != nil {
			return resp
		}
	}

	n.mergeEntriesLocked(req.Entries)

	if req.LeaderCommit > n.commitIndex {
		lastLogIndex := n.lastLogIndexLocked()

		n.commitIndex = minUint64(req.LeaderCommit, lastLogIndex)
	}
	resp.Term = n.currentTerm
	resp.Success = true

	return resp
}

func entriesAreContiguous(prevLogIndex uint64, entries []LogEntry) bool {
	expectedIndex := prevLogIndex + 1

	for _, entry := range entries {
		if entry.Index != expectedIndex {
			return false
		}
		expectedIndex++
	}
	return true
}

func (n *Node) mergeEntriesLocked(entries []LogEntry) {
	for i, incomingEntry := range entries {
		localEntry, exists := n.entryAtIndexLocked(incomingEntry.Index)
		if exists {
			if localEntry.Term == incomingEntry.Term {
				continue
			}

			// The same index has a different term.
			// Delete the conflicting entry and everything after it.
			n.log = n.log[:incomingEntry.Index-1]
			n.log = append(n.log, entries[i:]...)
			return
		}
		n.log = append(n.log, entries[i:]...)
		return
	}
}

func minUint64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}