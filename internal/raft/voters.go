package raft

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// ChangeVoters moves the cluster to exactly the voter set voters through one
// joint configuration (Begin, then Finalize), then drops every voter that left
// from the peer lists, as RemoveMember does. Each new voter must be a caught-up
// learner. The removals follow the applied Finalize, so the entries that carry
// them also tell the leaving voters the Finalize committed. It is safe to
// retry: a joint configuration moving to the same set is resumed, and a leader
// that left steps down on the Finalize and returns a not-leader error, so the
// retry on the new leader finishes the change.
func (n *Node) ChangeVoters(ctx context.Context, voters []string) error {
	if len(voters) == 0 {
		return fmt.Errorf("%w: the voter set cannot be empty", ErrInvalidMember)
	}
	for i, id := range voters {
		if strings.TrimSpace(id) == "" || strings.ContainsAny(id, " \t\r\n") {
			return fmt.Errorf("%w: ID must be nonempty and contain no whitespace", ErrInvalidMember)
		}
		if slices.Contains(voters[:i], id) {
			return fmt.Errorf("%w: voter %s is listed twice", ErrInvalidMember, id)
		}
	}
	return n.runMembershipChange(ctx, func(ctx context.Context) error {
		if err := n.moveVoters(ctx, voters); err != nil {
			return err
		}
		n.mu.RLock()
		departed := n.departedVotersLocked(voters)
		n.mu.RUnlock()
		for _, id := range departed {
			if _, err := n.Propose(ctx, Command{Type: CommandRemoveMember, Key: id}); err != nil {
				return err
			}
		}
		return nil
	})
}

// runMembershipChange runs change alone: voter changes are serialized, and
// each gets at most promotionTimeout.
func (n *Node) runMembershipChange(ctx context.Context, change func(context.Context) error) error {
	if ctx == nil {
		return fmt.Errorf("membership change context is required")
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
	return change(ctx)
}

// moveVoters takes the voter set to target, or finishes a joint configuration
// already moving there. Any other transition in progress is refused. The
// caller holds membershipGate.
func (n *Node) moveVoters(ctx context.Context, target []string) error {
	n.mu.RLock()
	if n.state != StateLeader {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
		n.mu.RUnlock()
		return err
	}
	term := n.currentTerm
	active, committed := n.voterConfiguration.Clone(), n.committedVoterConfiguration.Clone()
	n.mu.RUnlock()

	// The Begin entry is the active configuration until it commits; once the
	// Finalize entry is appended, the committed one still holds it.
	joint := active
	if !joint.Joint {
		joint = committed
	}
	if joint.Joint {
		if !sameVoterSet(joint.NewVoters, target) {
			return ErrConfigurationInProgress
		}
		for _, id := range addedVoters(joint.OldVoters, target) {
			if err := n.waitForPeerReplication(ctx, id, term, joint.Index); err != nil {
				return err
			}
		}
		return n.finishJointConfiguration(ctx, term, joint)
	}
	if sameVoterSet(committed.OldVoters, target) {
		return nil
	}

	added := addedVoters(committed.OldVoters, target)
	n.mu.RLock()
	for _, id := range added {
		role, known := n.peerRoles[id]
		switch {
		case !known:
			n.mu.RUnlock()
			return fmt.Errorf("%w: %s", ErrMemberNotFound, id)
		case role != MemberLearner:
			n.mu.RUnlock()
			return fmt.Errorf("%w: %s", ErrNotLearner, id)
		}
	}
	n.mu.RUnlock()
	for _, id := range added {
		if _, err := n.WaitLearner(ctx, id); err != nil {
			return err
		}
	}

	n.mu.RLock()
	if n.state != StateLeader || n.currentTerm != term || n.voterConfiguration.Joint || n.committedVoterConfiguration.Joint ||
		!sameVoterSet(n.committedVoterConfiguration.OldVoters, committed.OldVoters) {
		n.mu.RUnlock()
		return ErrLeadershipLost
	}
	n.mu.RUnlock()
	newVoters := slices.Clone(target)
	slices.Sort(newVoters)
	begin, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: committed.OldVoters,
		NewVoters: newVoters,
		Joint:     true,
	})
	if err != nil {
		return err
	}
	entry, err := n.Propose(ctx, begin)
	if err != nil {
		return err
	}
	for _, id := range added {
		if err := n.waitForPeerReplication(ctx, id, term, entry.Index); err != nil {
			return err
		}
	}
	return n.finishJointConfiguration(ctx, term, VoterConfiguration{OldVoters: committed.OldVoters, NewVoters: newVoters, Joint: true, Index: entry.Index})
}

// finishJointConfiguration waits for a Finalize entry already in the log for
// the joint configuration joint, or appends one.
func (n *Node) finishJointConfiguration(ctx context.Context, term uint64, joint VoterConfiguration) error {
	n.mu.RLock()
	var pending uint64
	for _, entry := range n.log {
		if entry.Index > joint.Index && entry.Command.Type == CommandFinalizeConfiguration {
			pending = entry.Index
		}
	}
	n.mu.RUnlock()
	if pending > 0 {
		n.signalReplicationAll()
		return n.waitForCommittedEntry(ctx, pending, term)
	}
	final, err := configurationCommand(CommandFinalizeConfiguration, VoterConfiguration{OldVoters: joint.NewVoters})
	if err != nil {
		return err
	}
	_, err = n.Propose(ctx, final)
	return err
}

// departedVotersLocked lists the members the last voter change to target took
// out of the voter set that are still in the peer list, this node included.
// A member removed since that change is skipped, even when a learner with its
// ID was added back.
func (n *Node) departedVotersLocked(target []string) []string {
	for i := len(n.log) - 1; i >= 0; i-- {
		entry := n.log[i]
		if entry.Command.Type != CommandBeginJointConfiguration {
			continue
		}
		configuration, err := decodeConfigurationCommand(entry.Command)
		if err != nil || !sameVoterSet(configuration.NewVoters, target) {
			return nil
		}
		var departed []string
		for _, id := range addedVoters(target, configuration.OldVoters) {
			removedSince := slices.ContainsFunc(n.log[i+1:], func(later LogEntry) bool {
				return later.Command.Type == CommandRemoveMember && later.Command.Key == id
			})
			if (id == n.id || n.peerAddresses[id] != "") && !removedSince {
				departed = append(departed, id)
			}
		}
		return departed
	}
	return nil
}

// addedVoters returns the members of target that are not in from.
func addedVoters(from, target []string) []string {
	var added []string
	for _, id := range target {
		if !containsVoter(from, id) {
			added = append(added, id)
		}
	}
	return added
}
