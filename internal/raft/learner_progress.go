package raft

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Errors from learner and membership operations.
var (
	ErrMemberNotFound = errors.New("member not found")
	ErrNotLearner     = errors.New("member is not a learner")
	ErrLeadershipLost = errors.New("leadership changed during learner wait")
)

const learnerWaitTimeout = 30 * time.Second

// MemberProgress is a local, leader-observed replication view, not an applied
// index or a guarantee of current reachability. Ready applies only to learners.
type MemberProgress struct {
	Peer
	MatchIndex     uint64
	ReplicationLag uint64
	ProgressKnown  bool
	Ready          bool
}

// MembershipProgress captures membership and replication indexes under one lock.
// Followers expose membership but never publish stale leader-side progress.
type MembershipProgress struct {
	SelfID      string
	SelfRole    MemberRole
	IsLeader    bool
	Term        uint64
	CommitIndex uint64
	Members     []MemberProgress
}

// MembershipProgress reports how far each learner has caught up, as seen by
// this node.
func (n *Node) MembershipProgress() MembershipProgress {
	n.mu.RLock()
	defer n.mu.RUnlock()
	view := MembershipProgress{
		SelfID: n.id, SelfRole: n.selfRole, IsLeader: n.state == StateLeader,
		Term: n.currentTerm, CommitIndex: n.commitIndex,
		Members: make([]MemberProgress, 0, len(n.peers)),
	}
	for _, id := range n.peers {
		peer := MemberProgress{Peer: Peer{ID: id, Address: n.peerAddresses[id], Role: n.peerRoles[id]}}
		ackTerm, acknowledged := n.replicationAckTerm[id]
		if view.IsLeader && acknowledged && ackTerm == n.currentTerm {
			peer.ProgressKnown = true
			peer.MatchIndex = n.matchIndex[id]
			if peer.MatchIndex < n.commitIndex {
				peer.ReplicationLag = n.commitIndex - peer.MatchIndex
			}
			peer.Ready = peer.Role == MemberLearner && peer.MatchIndex >= n.commitIndex
		}
		view.Members = append(view.Members, peer)
	}
	return view
}

// LearnerCatchUp describes replication through a fixed committed prefix in one
// leader term. It does not authorize promotion or prove state-machine application.
type LearnerCatchUp struct {
	ID          string
	Term        uint64
	TargetIndex uint64
	MatchIndex  uint64
}

// WaitLearner waits for a current-term acknowledgement covering the commit index
// captured at entry. A fixed target prevents ongoing writes from moving the goal.
// Every wait is capped at 30 seconds, even when the caller supplies no deadline.
func (n *Node) WaitLearner(ctx context.Context, id string) (LearnerCatchUp, error) {
	if ctx == nil {
		return LearnerCatchUp{}, fmt.Errorf("learner wait context is required")
	}
	if strings.TrimSpace(id) == "" || strings.ContainsAny(id, " \t\r\n") {
		return LearnerCatchUp{}, fmt.Errorf("%w: ID must be nonempty and contain no whitespace", ErrInvalidMember)
	}
	ctx, cancel := context.WithTimeout(ctx, learnerWaitTimeout)
	defer cancel()

	n.mu.RLock()
	if n.state != StateLeader {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
		n.mu.RUnlock()
		return LearnerCatchUp{}, err
	}
	if id == n.id {
		n.mu.RUnlock()
		return LearnerCatchUp{}, ErrNotLearner
	}
	role, exists := n.peerRoles[id]
	if !exists {
		n.mu.RUnlock()
		return LearnerCatchUp{}, fmt.Errorf("%w: %s", ErrMemberNotFound, id)
	}
	if role != MemberLearner {
		n.mu.RUnlock()
		return LearnerCatchUp{}, fmt.Errorf("%w: %s", ErrNotLearner, id)
	}
	result := LearnerCatchUp{ID: id, Term: n.currentTerm, TargetIndex: n.commitIndex}
	n.mu.RUnlock()

	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		n.mu.RLock()
		if n.state != StateLeader || n.currentTerm != result.Term {
			n.mu.RUnlock()
			return result, ErrLeadershipLost
		}
		result.MatchIndex = n.matchIndex[id]
		ackTerm, acknowledged := n.replicationAckTerm[id]
		if acknowledged && ackTerm == result.Term && result.MatchIndex >= result.TargetIndex {
			n.mu.RUnlock()
			return result, nil
		}
		progress := n.progressCh
		n.mu.RUnlock()
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-progress:
		}
	}
}
