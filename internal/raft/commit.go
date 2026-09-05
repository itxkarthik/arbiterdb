package raft

func (n *Node) advanceCommitIndexLocked() {
	if n.state != StateLeader {
		return
	}

	lastLogIndex := n.lastLogIndexLocked()
	majority := majorityFor(len(n.peers) + 1)

	for index := lastLogIndex; index > n.commitIndex; index-- {
		entry, exists := n.entryAtIndexLocked(index)
		if !exists {
			continue
		}

		// A leader only advance commitIndex using an entry from its current term
		if entry.Term != n.currentTerm {
			continue
		}

		replicaCount := 1 // Leader itself
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= index {
				replicaCount++
			}
		}
		if replicaCount >= majority {
			n.commitIndex = index
			n.logEventLocked("commit_advanced", "commit_index=%d replicas=%d", index, replicaCount)
			n.notifyProgressLocked()
			break
		}
	}
}
