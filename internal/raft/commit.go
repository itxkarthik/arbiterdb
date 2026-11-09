package raft

func (n *Node) advanceCommitIndexLocked() {
	if n.state != StateLeader {
		return
	}

	lastLogIndex := n.lastLogIndexLocked()
	voters := n.voterPeerIDsLocked()
	configuration := n.voterConfiguration.Clone()

	for index := lastLogIndex; index > n.commitIndex; index-- {
		entry, exists := n.entryAtIndexLocked(index)
		if !exists {
			continue
		}

		// A leader only advance commitIndex using an entry from its current term
		if entry.Term != n.currentTerm {
			continue
		}

		acknowledged := make(map[string]bool, len(voters)+1)
		acknowledged[n.id] = true
		for _, peer := range voters {
			if n.matchIndex[peer] >= index {
				acknowledged[peer] = true
			}
		}
		if configuration.HasQuorum(acknowledged) {
			n.commitIndex = index
			n.logEventLocked("commit_advanced", "commit_index=%d replicas=%d", index, len(acknowledged))
			n.notifyProgressLocked()
			break
		}
	}
}
