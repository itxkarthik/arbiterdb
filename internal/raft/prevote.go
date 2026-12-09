package raft

import "context"

// checkQuorumWindow is how recently a leader must have heard from a quorum of
// voters to stay leader: one maximum election timeout, after which a follower
// that has not heard from it would start an election anyway.
const checkQuorumWindow = maxElectionTimeout

// noteLeaderContactLocked records that leaderID, a leader of the current term,
// reached this node. PreVote refuses candidates while that contact is fresh.
func (n *Node) noteLeaderContactLocked(leaderID string) {
	n.leaderID = leaderID
	n.lastLeaderContact = n.now()
	n.resetElectionTimer()
}

// handlePreVoteLocked answers whether this node would vote for the candidate in
// req.Term. It never changes the term or the vote, so a node that cannot win,
// such as one returning from a partition, cannot force a healthy leader out by
// raising the term.
func (n *Node) handlePreVoteLocked(req RequestVoteRequest) RequestVoteResponse {
	response := RequestVoteResponse{Term: n.currentTerm}
	if req.Term <= n.currentTerm || req.CandidateID == "" {
		return response
	}
	if !configurationContains(n.voterConfiguration, n.id) || !configurationContains(n.voterConfiguration, req.CandidateID) {
		return response
	}
	// A leader, or a follower that heard from one recently, sees no reason
	// for an election.
	if n.state == StateLeader || (!n.lastLeaderContact.IsZero() && n.now().Sub(n.lastLeaderContact) < minElectionTimeout) {
		return response
	}
	response.VoteGranted = n.isCandidateLogUpToDateLocked(req.LastLogIndex, req.LastLogTerm)
	return response
}

// requestVotes sends request to every peer in addresses (peer ID -> address).
// The channel is buffered for every answer; callers read as many as they need.
func requestVotes(ctx context.Context, transport VoteTransport, addresses map[string]string, request RequestVoteRequest) <-chan voteResult {
	results := make(chan voteResult, len(addresses))
	for peerID, address := range addresses {
		go func() {
			response, err := transport.RequestVote(ctx, address, request)
			results <- voteResult{peerID: peerID, response: response, err: err}
		}()
	}
	return results
}

// preVote asks the voters whether this node could win an election in the next
// term. It returns the term it checked and whether to campaign.
func (n *Node) preVote(ctx context.Context) (uint64, bool) {
	n.mu.Lock()
	term := n.currentTerm
	if n.state == StateLeader || !configurationContains(n.voterConfiguration, n.id) {
		n.mu.Unlock()
		return term, false
	}
	configuration := n.voterConfiguration.Clone()
	granted := map[string]bool{n.id: true}
	transport := n.voteTransport
	if configuration.HasQuorum(granted) || transport == nil {
		n.mu.Unlock()
		return term, true
	}
	request := RequestVoteRequest{
		Term:         term + 1,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndexLocked(),
		LastLogTerm:  n.lastLogTermLocked(),
		PreVote:      true,
	}
	addresses := make(map[string]string)
	for _, peerID := range n.voterPeerIDsLocked() {
		addresses[peerID] = n.peerAddressLocked(peerID)
	}
	n.mu.Unlock()

	voteCtx, cancel := context.WithTimeout(ctx, voteRequestTimeout)
	defer cancel()
	results := requestVotes(voteCtx, transport, addresses, request)
	for range addresses {
		var result voteResult
		select {
		case <-voteCtx.Done():
			return term, false
		case result = <-results:
		}
		if result.err != nil {
			continue
		}
		if result.response.VoteGranted {
			granted[result.peerID] = true
			if configuration.HasQuorum(granted) {
				return term, true
			}
			continue
		}
		// A refusal from a later term: adopt it rather than campaign.
		if result.response.Term > term {
			n.mu.Lock()
			if result.response.Term > n.currentTerm {
				_ = n.becomeFollowerLocked(result.response.Term)
			}
			n.mu.Unlock()
			return term, false
		}
	}
	return term, false
}

// recordPeerContactLocked notes that peer answered this leader in its term.
func (n *Node) recordPeerContactLocked(peer string) {
	n.peerContact[peer] = n.now()
}

// checkQuorum steps a leader down when the voters it heard from within the
// last election timeout do not form a quorum, so a leader cut off from the
// majority stops accepting proposals that can never commit.
func (n *Node) checkQuorum() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != StateLeader {
		return
	}
	now := n.now()
	if now.Sub(n.leaderSince) < checkQuorumWindow {
		return
	}
	reached := map[string]bool{n.id: true}
	for peer, contact := range n.peerContact {
		if now.Sub(contact) <= checkQuorumWindow {
			reached[peer] = true
		}
	}
	if n.voterConfiguration.HasQuorum(reached) {
		return
	}
	n.metrics.checkQuorumStepDowns.Add(1)
	n.logEventLocked("check_quorum_step_down", "window=%s", checkQuorumWindow)
	_ = n.becomeFollowerLocked(n.currentTerm)
}
