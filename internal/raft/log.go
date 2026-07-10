package raft

import "fmt"

func (n *Node) appendEntry(command Command) (LogEntry, error) {
	if err := command.Validate(); err != nil {
		return LogEntry{}, err
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	nextIndex := uint64(1)
	if len(n.log) > 0 {
		nextIndex = n.log[len(n.log)-1].Index + 1
	}

	entry := LogEntry{
		Index:   nextIndex,
		Term:    n.currentTerm,
		Command: command,
	}

	n.log = append(n.log, entry)
	return entry, nil
}

func (n *Node) LastLogIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.lastLogIndexLocked()
}

func (n *Node) lastLogIndexLocked() uint64 {
	if len(n.log) == 0 {
		return 0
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
		return 0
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
