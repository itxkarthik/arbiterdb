package raft

import (
	"errors"
	"slices"
)

func (n *Node) appendEntry(command Command) (LogEntry, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.appendEntryLocked(command)
}

func (n *Node) appendEntryLocked(command Command) (LogEntry, error) {
	if err := command.Validate(); err != nil {
		return LogEntry{}, err
	}
	if command.Type == CommandBeginJointConfiguration || command.Type == CommandFinalizeConfiguration {
		if _, err := n.validateConfigurationTransitionLocked(command, n.voterConfiguration, n.lastLogIndexLocked()+1); err != nil {
			return LogEntry{}, err
		}
	}

	nextIndex := n.lastLogIndexLocked() + 1

	entry := LogEntry{
		Index:   nextIndex,
		Term:    n.currentTerm,
		Command: command,
	}

	if err := n.persistAppendedLogEntriesLocked([]LogEntry{entry}); err != nil {
		return LogEntry{}, err
	}

	n.log = append(n.log, entry)
	if err := n.recomputeVoterConfigurationLocked(); err != nil {
		n.log = n.log[:len(n.log)-1]
		rollbackErr := n.persistLogEntriesLocked(n.log)
		recomputeErr := n.recomputeVoterConfigurationLocked()
		return LogEntry{}, errors.Join(err, rollbackErr, recomputeErr)
	}
	return entry, nil
}

// LastLogIndex returns the index of the last log entry, counting the snapshot.
func (n *Node) LastLogIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.lastLogIndexLocked()
}

func (n *Node) lastLogIndexLocked() uint64 {
	if len(n.log) == 0 {
		return n.lastIncludedIndex
	}
	return n.log[len(n.log)-1].Index
}

// LastLogTerm returns the term of the last log entry, counting the snapshot.
func (n *Node) LastLogTerm() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.lastLogTermLocked()
}

func (n *Node) lastLogTermLocked() uint64 {
	if len(n.log) == 0 {
		return n.lastIncludedTerm
	}
	return n.log[len(n.log)-1].Term
}

// LogEntries returns a copy of the entries kept after the snapshot.
func (n *Node) LogEntries() []LogEntry {
	n.mu.RLock()
	defer n.mu.RUnlock()

	entries := make([]LogEntry, len(n.log))
	copy(entries, n.log)

	return entries
}

func (n *Node) entryAtIndexLocked(index uint64) (LogEntry, bool) {
	if index == n.lastIncludedIndex && index != 0 {
		return LogEntry{Index: index, Term: n.lastIncludedTerm}, true
	}
	if index <= n.lastIncludedIndex {
		return LogEntry{}, false
	}

	position := index - n.lastIncludedIndex - 1
	if position >= uint64(len(n.log)) {
		return LogEntry{}, false
	}
	entry := n.log[position]

	if entry.Index != index {
		return LogEntry{}, false
	}

	return entry, true
}

func (n *Node) matchesPreviousLogLocked(index uint64, term uint64) bool {
	if index == 0 {
		return term == 0
	}
	entry, exists := n.entryAtIndexLocked(index)
	if !exists {
		return false
	}
	return entry.Term == term
}

func (n *Node) termAtIndexLocked(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index == n.lastIncludedIndex {
		return n.lastIncludedTerm, true
	}

	entry, exists := n.entryAtIndexLocked(index)
	if !exists {
		return 0, false
	}
	return entry.Term, true
}

// Batch limits keep each AppendEntries request well under the gRPC message
// limit; the leader keeps sending batches while a follower is behind.
const (
	maxAppendEntries      = 512
	maxAppendEntriesBytes = 1 << 20
)

func (n *Node) entriesFromIndexLocked(index uint64) ([]LogEntry, bool) {
	lastLogIndex := n.lastLogIndexLocked()

	if index == 0 || index > lastLogIndex+1 {
		return nil, false
	}

	if index == lastLogIndex+1 {
		return nil, true
	}

	start := int(index - n.lastIncludedIndex - 1)
	end, size := start, 0
	for end < len(n.log) && end-start < maxAppendEntries {
		command := n.log[end].Command
		size += len(command.Key) + len(command.Value) + len(command.RequestID) + 32
		if end > start && size > maxAppendEntriesBytes {
			break // always send at least one entry
		}
		end++
	}
	return slices.Clone(n.log[start:end]), true
}
