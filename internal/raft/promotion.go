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
// consensus. It is safe to retry: a committed joint transition is resumed.
func (n *Node) PromoteLearner(ctx context.Context, id string) error {
	if ctx == nil {
		return fmt.Errorf("promotion context is required")
	}
	if strings.TrimSpace(id) == "" || strings.ContainsAny(id, " \t\r\n") {
		return fmt.Errorf("%w: ID must be nonempty and contain no whitespace", ErrInvalidMember)
	}
	ctx, cancel := context.WithTimeout(ctx, promotionTimeout)
	defer cancel()
	select {
	case n.membershipGate <- struct{}{}:
		defer func() { <-n.membershipGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	n.mu.RLock()
	if n.state != StateLeader {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
		n.mu.RUnlock()
		return err
	}
	term := n.currentTerm
	configuration := n.voterConfiguration.Clone()
	role, memberExists := n.peerRoles[id]
	if !configuration.Joint && configurationContains(configuration, id) {
		n.mu.RUnlock()
		return nil
	}
	if configuration.Joint {
		if !configurationContains(configuration, id) || containsVoter(configuration.OldVoters, id) {
			n.mu.RUnlock()
			return ErrConfigurationInProgress
		}
	} else {
		if !memberExists {
			n.mu.RUnlock()
			return fmt.Errorf("%w: %s", ErrMemberNotFound, id)
		}
		if role != MemberLearner {
			n.mu.RUnlock()
			return fmt.Errorf("%w: %s", ErrNotLearner, id)
		}
	}
	n.mu.RUnlock()

	if configuration.Joint {
		if index, found := n.pendingFinalConfiguration(id); found {
			return n.waitForCommittedEntry(ctx, index, term)
		}
		if err := n.waitForPeerReplication(ctx, id, term, configuration.Index); err != nil {
			return err
		}
	}

	if !configuration.Joint {
		if _, err := n.WaitLearner(ctx, id); err != nil {
			return err
		}
		n.mu.RLock()
		if n.state != StateLeader || n.currentTerm != term || n.voterConfiguration.Joint || n.committedVoterConfiguration.Joint {
			n.mu.RUnlock()
			return ErrLeadershipLost
		}
		oldVoters := append([]string(nil), n.committedVoterConfiguration.OldVoters...)
		n.mu.RUnlock()
		// Concat copies: appending to oldVoters could reuse its spare capacity
		// and the sort would then reorder oldVoters in place.
		newVoters := slices.Concat(oldVoters, []string{id})
		slices.Sort(newVoters)
		jointCommand, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
			OldVoters: oldVoters,
			NewVoters: newVoters,
			Joint:     true,
		})
		if err != nil {
			return err
		}
		jointEntry, err := n.Propose(ctx, jointCommand)
		if err != nil {
			return err
		}
		configuration.Index = jointEntry.Index
		if err := n.waitForPeerReplication(ctx, id, term, jointEntry.Index); err != nil {
			return err
		}
	}

	n.mu.RLock()
	if n.state != StateLeader || n.currentTerm != term || !n.voterConfiguration.Joint || !configurationContains(n.voterConfiguration, id) {
		n.mu.RUnlock()
		return ErrLeadershipLost
	}
	newVoters := append([]string(nil), n.voterConfiguration.NewVoters...)
	n.mu.RUnlock()

	finalCommand, err := configurationCommand(CommandFinalizeConfiguration, VoterConfiguration{OldVoters: newVoters})
	if err != nil {
		return err
	}
	_, err = n.Propose(ctx, finalCommand)
	return err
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

func (n *Node) pendingFinalConfiguration(id string) (uint64, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, entry := range n.log {
		if entry.Command.Type != CommandFinalizeConfiguration {
			continue
		}
		configuration, err := decodeConfigurationCommand(entry.Command)
		if err == nil && sameVoterSet(configuration.OldVoters, n.voterConfiguration.NewVoters) && containsVoter(configuration.OldVoters, id) {
			return entry.Index, true
		}
	}
	return 0, false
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
	if n.state != StateLeader || n.currentTerm != term || !n.voterConfiguration.Joint || n.hasPendingFinalizeLocked() {
		n.mu.RUnlock()
		return
	}
	newVoters := append([]string(nil), n.voterConfiguration.NewVoters...)
	n.mu.RUnlock()

	command, err := configurationCommand(CommandFinalizeConfiguration, VoterConfiguration{OldVoters: newVoters})
	if err == nil {
		_, err = n.Propose(ctx, command)
	}
	n.mu.Lock()
	if err != nil {
		n.logEventLocked("joint_configuration_resume_failed", "error", err)
	} else {
		n.logEventLocked("joint_configuration_resumed", "voters", newVoters)
	}
	n.mu.Unlock()
}

// hasPendingFinalizeLocked reports whether the log already holds the final
// entry for the active joint configuration.
func (n *Node) hasPendingFinalizeLocked() bool {
	for _, entry := range n.log {
		if entry.Index > n.voterConfiguration.Index && entry.Command.Type == CommandFinalizeConfiguration {
			return true
		}
	}
	return false
}
