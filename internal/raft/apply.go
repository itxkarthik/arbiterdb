package raft

func (n *Node) runApplyLoop() {
	for {
		n.mu.Lock()

		for n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		nextIndex := n.lastApplied + 1
		entry, ok := n.entryAtIndexLocked(nextIndex)
		if !ok {
			n.mu.Unlock()
			continue
		}
		msg := ApplyMsg {
			Index:   entry.Index,
			Term:    entry.Term,
			Command: entry.Command,
		}
		n.mu.Unlock()
		n.applyCh <- msg

		n.mu.Lock()

		if n.lastApplied < nextIndex {
			n.lastApplied = nextIndex
		}
		
		n.mu.Unlock()
	}
}