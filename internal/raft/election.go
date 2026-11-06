package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrStaleTerm              = errors.New("stale term")
	ErrInvalidStateTransition = errors.New("invalid Raft state transition")
)

const voteRequestTimeout = 100 * time.Millisecond

type voteResult struct {
	response RequestVoteResponse
	err      error
}

func (n *Node) startElection() (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.startElectionLocked()
}

func (n *Node) startElectionLocked() (uint64, error) {
	if n.selfRole != MemberVoter {
		return n.currentTerm, fmt.Errorf("%w: learner cannot start election", ErrInvalidStateTransition)
	}
	if n.state == StateLeader {
		return n.currentTerm, fmt.Errorf(
			"%w: Leader cannot start election",
			ErrInvalidStateTransition,
		)
	}
	term := n.currentTerm + 1
	if err := n.persistStateLocked(term, n.id); err != nil {
		return n.currentTerm, err
	}

	n.currentTerm = term
	n.state = StateCandidate
	n.votedFor = n.id
	n.leaderID = ""

	n.nextIndex = make(map[string]uint64)
	n.matchIndex = make(map[string]uint64)
	n.replicationAckTerm = make(map[string]uint64)
	n.replicationLocks = make(map[string]*sync.Mutex)

	n.metrics.electionsStarted.Add(1)
	n.logEventLocked("election_started", "")
	n.notifyProgressLocked()

	return n.currentTerm, nil
}

func (n *Node) becomeLeader() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.becomeLeaderLocked()
}

func (n *Node) becomeLeaderLocked() error {
	if n.selfRole != MemberVoter {
		return fmt.Errorf("%w: learner cannot become leader", ErrInvalidStateTransition)
	}
	if n.state != StateCandidate {
		return fmt.Errorf(
			"%w: node in state %s cannot become leader",
			ErrInvalidStateTransition,
			n.state,
		)
	}
	n.state = StateLeader
	n.leaderID = n.id
	n.metrics.leaderChanges.Add(1)
	n.logEventLocked("leader_elected", "")

	lastLogIndex := n.lastLogIndexLocked()

	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.peers))
	n.replicationAckTerm = make(map[string]uint64, len(n.peers))
	n.replicationLocks = make(map[string]*sync.Mutex, len(n.peers))

	for _, peer := range n.peers {
		n.nextIndex[peer] = lastLogIndex + 1
		n.matchIndex[peer] = 0
		n.replicationLocks[peer] = &sync.Mutex{}
	}
	n.notifyProgressLocked()
	return nil
}

func (n *Node) becomeFollower(term uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.becomeFollowerLocked(term)
}

func (n *Node) becomeFollowerLocked(term uint64) error {
	if term < n.currentTerm {
		return fmt.Errorf(
			"%w: received term %d, current term is %d",
			ErrStaleTerm,
			term,
			n.currentTerm,
		)
	}
	previousState := n.state
	previousTerm := n.currentTerm
	votedFor := n.votedFor
	if term > n.currentTerm {
		votedFor = ""
		if err := n.persistStateLocked(term, votedFor); err != nil {
			return err
		}
	}

	n.currentTerm = term
	n.votedFor = votedFor
	n.state = StateFollower
	n.leaderID = ""

	n.nextIndex = make(map[string]uint64)
	n.matchIndex = make(map[string]uint64)
	n.replicationAckTerm = make(map[string]uint64)
	n.replicationLocks = make(map[string]*sync.Mutex)

	if previousState != StateFollower || previousTerm != term {
		n.logEventLocked("became_follower", "previous_state=%s previous_term=%d", previousState.String(), previousTerm)
	}
	n.notifyProgressLocked()

	return nil
}

func (n *Node) runElection(ctx context.Context) {
	n.mu.Lock()

	term, err := n.startElectionLocked()
	if err != nil {
		n.mu.Unlock()
		return
	}

	request := RequestVoteRequest{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndexLocked(),
		LastLogTerm:  n.lastLogTermLocked(),
	}

	peers := n.voterPeerIDsLocked()
	peerAddresses := make(map[string]string, len(peers))
	for _, peerID := range peers {
		peerAddresses[peerID] = n.peerAddressLocked(peerID)
	}
	transport := n.voteTransport
	majority := majorityFor(len(peers) + 1)

	// A single-node cluster already has a majority from its own vote
	if majority == 1 {
		_ = n.becomeLeaderLocked()
		n.mu.Unlock()
		return
	}

	n.mu.Unlock()

	// Without a transport, this node cannot contact peers to request votes
	// It remains in the candidate state until the next election timeout
	if transport == nil {
		return
	}

	electionCtx, cancel := context.WithTimeout(ctx, voteRequestTimeout)
	defer cancel()

	results := make(chan voteResult, len(peers))

	for _, peer := range peers {
		go func(peerID string) {
			voteResp, err := transport.RequestVote(electionCtx, peerAddresses[peerID], request)
			select {
			case results <- voteResult{response: voteResp, err: err}:
			case <-electionCtx.Done():
				return
			}
		}(peer)
	}

	votes := 1
	wonElection := false
	remaining := len(peers)

	for remaining > 0 {
		select {
		case <-electionCtx.Done():
			return
		case result := <-results:
			remaining--
			if result.err != nil {
				continue
			}

			n.mu.Lock()

			// Any higher term received from a peer cancels the election
			if result.response.Term > n.currentTerm {
				_ = n.becomeFollowerLocked(result.response.Term)
				n.mu.Unlock()
				return
			}

			// Count the vote if the response term matches the current term
			if !wonElection && n.state == StateCandidate && n.currentTerm == term && result.response.Term == term && result.response.VoteGranted {
				votes++
				if votes >= majority {
					if err := n.becomeLeaderLocked(); err == nil {
						wonElection = true
					}
				}
			}
			n.mu.Unlock()
		}
	}
}

func majorityFor(clusterSize int) int {
	return (clusterSize / 2) + 1
}
