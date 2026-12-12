package raft

import (
	"errors"
	"fmt"
)

// HandleAppendEntries answers a leader's AppendEntries RPC: it checks the term
// and log match, stores new entries and advances the commit index.
func (n *Node) HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse {
	n.metrics.appendEntriesReceived.Add(1)
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.handleAppendEntriesLocked(req)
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
	n.noteLeaderContactLocked(req.LeaderID)

	if !n.matchesPreviousLogLocked(req.PrevLogIndex, req.PrevLogTerm) {
		resp.ConflictIndex, resp.ConflictTerm = n.conflictHintLocked(req.PrevLogIndex)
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

	if err := n.mergeEntriesLocked(req.Entries); err != nil {
		return resp
	}

	// Figure 2: commit only up to the last entry this request verified. Entries
	// past it may be stale leftovers that a batched request did not cover.
	lastNewIndex := req.PrevLogIndex + uint64(len(req.Entries))
	if newCommitIndex := min(req.LeaderCommit, lastNewIndex); newCommitIndex > n.commitIndex {
		n.commitIndex = newCommitIndex
		n.notifyProgressLocked()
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

func (n *Node) mergeEntriesLocked(entries []LogEntry) error {
	for i, incomingEntry := range entries {
		if incomingEntry.Index <= n.lastIncludedIndex {
			continue
		}
		entryOffset := incomingEntry.Index - n.lastIncludedIndex - 1
		if entryOffset < uint64(len(n.log)) {
			localEntry := n.log[entryOffset]
			if localEntry.Term == incomingEntry.Term {
				if localEntry.Command != incomingEntry.Command {
					return fmt.Errorf("log entries at index %d have the same term but different commands", incomingEntry.Index)
				}
				continue
			}
			if incomingEntry.Index <= n.commitIndex {
				return fmt.Errorf("refusing to overwrite committed log entry %d", incomingEntry.Index)
			}

			// A conflict replaces an existing suffix, so this remains an atomic
			// full-log rewrite rather than an append operation.
			oldLog := append([]LogEntry(nil), n.log...)
			merged := make([]LogEntry, 0, int(entryOffset)+len(entries)-i)
			merged = append(merged, n.log[:entryOffset]...)
			merged = append(merged, entries[i:]...)
			if err := n.persistLogEntriesLocked(merged); err != nil {
				return err
			}
			n.log = merged
			if err := n.recomputeVoterConfigurationLocked(); err != nil {
				rollbackErr := n.persistLogEntriesLocked(oldLog)
				n.log = oldLog
				_ = n.recomputeVoterConfigurationLocked()
				return errors.Join(err, rollbackErr)
			}
			return nil
		}
		if entryOffset != uint64(len(n.log)) {
			return fmt.Errorf("incoming log entry %d leaves a gap after local index %d", incomingEntry.Index, n.lastLogIndexLocked())
		}

		oldLog := append([]LogEntry(nil), n.log...)
		appended := entries[i:]
		if err := n.persistAppendedLogEntriesLocked(appended); err != nil {
			return err
		}
		n.log = append(n.log, appended...)
		if err := n.recomputeVoterConfigurationLocked(); err != nil {
			rollbackErr := n.persistLogEntriesLocked(oldLog)
			n.log = oldLog
			_ = n.recomputeVoterConfigurationLocked()
			return errors.Join(err, rollbackErr)
		}
		return nil
	}
	return nil
}

// conflictHintLocked lets the leader skip a whole mismatching term per round
// trip instead of one index.
func (n *Node) conflictHintLocked(prevLogIndex uint64) (index, term uint64) {
	lastLogIndex := n.lastLogIndexLocked()
	if prevLogIndex > lastLogIndex {
		return lastLogIndex + 1, 0
	}
	if prevLogIndex < n.lastIncludedIndex {
		return n.lastIncludedIndex + 1, 0 // our prefix is committed and matches
	}
	term, _ = n.termAtIndexLocked(prevLogIndex)
	index = prevLogIndex
	for index > n.lastIncludedIndex+1 {
		if previous, _ := n.termAtIndexLocked(index - 1); previous != term {
			break
		}
		index--
	}
	return index, term
}
