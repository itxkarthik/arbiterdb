package raft

import "fmt"

func (n *Node) appendEntry(command Command) (LogEntry, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.appendEntryLocked(command)
}

func (n *Node) appendEntryLocked(command Command) (LogEntry, error) {
	if err := command.Validate(); err != nil {
		return LogEntry{}, err
	}

	nextIndex := n.lastLogIndexLocked() + 1

	entry := LogEntry{
		Index:   nextIndex,
		Term:    n.currentTerm,
		Command: command,
	}

	entries := append(append([]LogEntry(nil), n.log...), entry)
	if err := n.persistLogEntriesLocked(entries); err != nil {
		return LogEntry{}, err
	}

	n.log = entries
	return entry, nil
}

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

func (n *Node) LogEntries() []LogEntry {
	n.mu.RLock()
	defer n.mu.RUnlock()

	entries := make([]LogEntry, len(n.log))
	copy(entries, n.log)

	return entries
}

func (n *Node) validateProgressLocked() error {
	lastLogIndex := n.lastLogIndexLocked()

	if n.commitIndex > lastLogIndex {
		return fmt.Errorf(
			"commit index %d exceeds last log index %d", n.commitIndex, lastLogIndex,
		)
	}

	if n.lastApplied > n.commitIndex {
		return fmt.Errorf(
			"last applied index %d exceeds commit index %d", n.lastApplied, n.commitIndex,
		)
	}

	return nil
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

func (n *Node) entriesFromIndexLocked(index uint64) ([]LogEntry, bool) {
	lastLogIndex := n.lastLogIndexLocked()

	if index == 0 || index > lastLogIndex+1 {
		return nil, false
	}

	if index == lastLogIndex+1 {
		return nil, true
	}

	start := int(index - n.lastIncludedIndex - 1)
	entries := make([]LogEntry, len(n.log[start:]))
	copy(entries, n.log[start:])

	return entries, true
}
