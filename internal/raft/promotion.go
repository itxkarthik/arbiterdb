package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// ErrConfigurationInProgress is returned when a voter change is requested
// while another one is still in progress.
var ErrConfigurationInProgress = errors.New("a voter configuration transition is already in progress")

const promotionTimeout = 30 * time.Second

// PromoteLearner moves a caught-up learner to the voter set using joint
// consensus: a voter change that adds one member. It is safe to retry: a
// committed joint transition is resumed.
func (n *Node) PromoteLearner(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" || strings.ContainsAny(id, " \t\r\n") {
		return fmt.Errorf("%w: ID must be nonempty and contain no whitespace", ErrInvalidMember)
	}
	return n.runMembershipChange(ctx, func(ctx context.Context) error {
		n.mu.RLock()
		voters := slices.Clone(n.committedVoterConfiguration.OldVoters)
		n.mu.RUnlock()
		if !containsVoter(voters, id) {
			voters = append(voters, id)
		}
		return n.moveVoters(ctx, voters)
	})
}

func (n *Node) waitForPeerReplication(ctx context.Context, peerID string, term, index uint64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n.mu.RLock()
		if n.state != StateLeader || n.currentTerm != term {
			n.mu.RUnlock()
			return ErrLeadershipLost
		}
		ackTerm, acknowledged := n.replicationAckTerm[peerID]
		if acknowledged && ackTerm == term && n.matchIndex[peerID] >= index {
			n.mu.RUnlock()
			return nil
		}
		progress := n.progressCh
		n.mu.RUnlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-progress:
		}
	}
}

func (n *Node) waitForCommittedEntry(ctx context.Context, index, term uint64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n.mu.RLock()
		if n.lastApplied >= index {
			n.mu.RUnlock()
			return nil
		}
		if n.applyErr != nil {
			err := n.applyErr
			n.mu.RUnlock()
			return fmt.Errorf("configuration entry %d could not be applied: %w", index, err)
		}
		if n.state != StateLeader || n.currentTerm != term {
			n.mu.RUnlock()
			return ErrLeadershipLost
		}
		progress := n.progressCh
		n.mu.RUnlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-progress:
		}
	}
}

func containsVoter(voters []string, id string) bool {
	for _, voter := range voters {
		if voter == id {
			return true
		}
	}
	return false
}

// resumeJointConfiguration finalizes a joint configuration inherited by a new
// leader. Without it the cluster stays on the stricter joint quorum until an
// operator happens to retry promote-learner against the new leader.
func (n *Node) resumeJointConfiguration(ctx context.Context, term uint64) {
	ctx, cancel := context.WithTimeout(ctx, promotionTimeout)
	defer cancel()
	select {
	case n.membershipGate <- struct{}{}:
		defer func() { <-n.membershipGate }()
	case <-ctx.Done():
		return
	}

	n.mu.RLock()
	if n.state != StateLeader || n.currentTerm != term || !n.voterConfiguration.Joint {
		n.mu.RUnlock()
		return
	}
	joint := n.voterConfiguration.Clone()
	n.mu.RUnlock()

	err := n.finishJointConfiguration(ctx, term, joint)
	n.mu.Lock()
	if err != nil {
		n.logEventLocked("joint_configuration_resume_failed", "error", err)
	} else {
		n.logEventLocked("joint_configuration_resumed", "voters", joint.NewVoters)
	}
	n.mu.Unlock()
}
