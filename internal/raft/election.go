package raft

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	ErrStaleTerm              = errors.New("stale term")
	ErrInvalidStateTransition = errors.New("invalid Raft state transition")
)

const voteRequestTimeout = 100 * time.Millisecond

type voteResult struct {
	peerID   string
	response RequestVoteResponse
	err      error
}

func (n *Node) startElection() (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.startElectionLocked()
}

func (n *Node) startElectionLocked() (uint64, error) {
	if !configurationContains(n.voterConfiguration, n.id) {
		return n.currentTerm, fmt.Errorf("%w: non-voter cannot start election", ErrInvalidStateTransition)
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
	n.replicationLocks = make(map[string]*peerReplicator)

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
	if !configurationContains(n.voterConfiguration, n.id) {
		return fmt.Errorf("%w: non-voter cannot become leader", ErrInvalidStateTransition)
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
	n.replicationLocks = make(map[string]*peerReplicator, len(n.peers))

	for _, peer := range n.peers {
		n.nextIndex[peer] = lastLogIndex + 1
		n.matchIndex[peer] = 0
		n.replicationLocks[peer] = &peerReplicator{}
	}
	n.notifyProgressLocked()
	return nil
}

// becomeLeaderForTermLocked appends a current-term no-op when this leader has
// an inherited uncommitted suffix. Committing it makes that suffix commit-able.
func (n *Node) becomeLeaderForTermLocked() error {
	if err := n.becomeLeaderLocked(); err != nil {
		return err
	}
	if n.lastLogIndexLocked() <= n.commitIndex {
		return nil
	}
	entry, err := n.appendEntryLocked(Command{Type: CommandNoop})
	if err != nil {
		n.state = StateFollower
		n.leaderID = ""
		n.logEventLocked("leader_noop_failed", "error=%q", err)
		n.notifyProgressLocked()
		return err
	}
	n.logEventLocked("leader_noop_appended", "index=%d", entry.Index)
	n.advanceCommitIndexLocked()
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
	n.replicationLocks = make(map[string]*peerReplicator)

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
	configuration := n.voterConfiguration.Clone()
	peerAddresses := make(map[string]string, len(peers))
	for _, peerID := range peers {
		peerAddresses[peerID] = n.peerAddressLocked(peerID)
	}
	transport := n.voteTransport
	acknowledged := map[string]bool{n.id: true}

	// A single-node stable configuration can elect itself immediately.
	if configuration.HasQuorum(acknowledged) {
		if n.becomeLeaderForTermLocked() == nil {
			n.mu.Unlock()
			go n.signalReplicationAll()
			go n.resumeJointConfiguration(ctx, term)
			return
		}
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
			case results <- voteResult{peerID: peerID, response: voteResp, err: err}:
			case <-electionCtx.Done():
				return
			}
		}(peer)
	}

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
				acknowledged[result.peerID] = true
				if configuration.HasQuorum(acknowledged) {
					if err := n.becomeLeaderForTermLocked(); err == nil {
						wonElection = true
						// Start now: a slow peer can make the loop exit on its
						// timeout without reaching any code after it.
						go n.signalReplicationAll()
						go n.resumeJointConfiguration(ctx, term)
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
