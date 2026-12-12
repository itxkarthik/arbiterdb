package raft

// HandleRequestVote answers a candidate's RequestVote or pre-vote RPC.
func (n *Node) HandleRequestVote(req RequestVoteRequest) RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.handleRequestVoteLocked(req)
}

func (n *Node) handleRequestVoteLocked(req RequestVoteRequest) RequestVoteResponse {
	if req.PreVote {
		return n.handlePreVoteLocked(req)
	}
	response := RequestVoteResponse{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	// Candidate term is lower than ours, reject
	if req.Term < n.currentTerm {
		return response
	}

	// Candidate term is higher than ours, update term and vote
	if req.Term > n.currentTerm {
		if err := n.becomeFollowerLocked(req.Term); err != nil {
			return response
		}
	}

	// The term may have changed after becoming follower, update response
	response.Term = n.currentTerm

	// Learners track terms but never grant votes or influence elections.
	if !configurationContains(n.voterConfiguration, n.id) || !configurationContains(n.voterConfiguration, req.CandidateID) {
		return response
	}

	if req.CandidateID == "" {
		return response
	}

	canVote := n.votedFor == "" || n.votedFor == req.CandidateID
	if !canVote {
		return response
	}

	if !n.isCandidateLogUpToDateLocked(
		req.LastLogIndex,
		req.LastLogTerm,
	) {
		return response
	}

	if err := n.persistStateLocked(n.currentTerm, req.CandidateID); err != nil {
		return response
	}

	n.votedFor = req.CandidateID
	response.VoteGranted = true
	n.resetElectionTimer()
	return response
}

func (n *Node) isCandidateLogUpToDateLocked(candidateLastLogIndex uint64, candidateLastLogTerm uint64) bool {
	localLastLogTerm := n.lastLogTermLocked()
	localLastLogIndex := n.lastLogIndexLocked()

	if candidateLastLogTerm != localLastLogTerm {
		return candidateLastLogTerm > localLastLogTerm
	}

	return candidateLastLogIndex >= localLastLogIndex
}
