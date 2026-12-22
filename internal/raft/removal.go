package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// RemoveMember removes a voter or learner. A voter first leaves the voter set
// through joint consensus (Begin, then Finalize), which demotes it to a
// learner; a CommandRemoveMember entry then drops it from every node's peer
// list, so it stops receiving entries. A leader removing itself steps down
// once the Finalize entry commits and returns a not-leader error: retrying on
// the new leader finishes the removal, because the member is a learner by then.
func (n *Node) RemoveMember(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" || strings.ContainsAny(id, " \t\r\n") {
		return fmt.Errorf("%w: ID must be nonempty and contain no whitespace", ErrInvalidMember)
	}
	return n.runMembershipChange(ctx, func(ctx context.Context) error {
		n.mu.RLock()
		if n.state != StateLeader {
			err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
			n.mu.RUnlock()
			return err
		}
		voters := slices.Clone(n.committedVoterConfiguration.OldVoters)
		known := containsVoter(voters, id) || (id != n.id && n.peerAddresses[id] != "")
		joint := n.voterConfiguration.Joint || n.committedVoterConfiguration.Joint
		n.mu.RUnlock()

		if !known {
			return fmt.Errorf("%w: %s", ErrMemberNotFound, id)
		}
		// The committed voter set still lists the member while a joint
		// configuration removing it is in progress, so a retry resumes it.
		if containsVoter(voters, id) {
			remaining := slices.DeleteFunc(voters, func(voter string) bool { return voter == id })
			if len(remaining) == 0 {
				return fmt.Errorf("%w: cannot remove the last voter", ErrInvalidMember)
			}
			if err := n.moveVoters(ctx, remaining); err != nil {
				return err
			}
		} else if joint {
			// A member the joint configuration is adding would be skipped on apply.
			return ErrConfigurationInProgress
		}
		// After removing itself this node is no longer leader, so this returns a
		// not-leader error and the client finishes the removal on the new leader.
		_, err := n.Propose(ctx, Command{Type: CommandRemoveMember, Key: id})
		return err
	})
}

// applyRemoveMemberLocked drops a member that is no longer a voter. It never
// fails: an apply error would halt this node's apply loop. Every node applies
// the same entries in order, so skipping a still-voting or unknown member is
// the same decision everywhere.
func (n *Node) applyRemoveMemberLocked(id string, index uint64) error {
	// The committed set reflects exactly the entries applied before this one;
	// the active set can include later, unapplied entries (a re-add and
	// promotion of the same ID) and would wrongly skip this removal.
	if configurationContains(n.committedVoterConfiguration, id) {
		n.logEventLocked("remove_member_skipped", "member", id, "index", index, "reason", "voter")
		return nil
	}
	if id == n.id {
		// The leader stops replicating to this node; it keeps its data and
		// never campaigns, since it is not a voter.
		n.logEventLocked("removed_from_cluster", "index", index)
		return nil
	}
	if n.peerAddresses[id] == "" {
		return nil
	}

	if err := n.dropPeersLocked([]string{id}); err != nil {
		return fmt.Errorf("persist member removal: %w", err)
	}
	n.logEventLocked("member_removed", "member", id, "index", index)
	return nil
}

// dropPeersLocked persists a peer directory without ids, then forgets them.
func (n *Node) dropPeersLocked(ids []string) error {
	dropped := func(id string) bool { return slices.Contains(ids, id) }
	membership := n.membershipLocked()
	membership.Peers = slices.DeleteFunc(membership.Peers, func(peer Peer) bool { return dropped(peer.ID) })
	membership.LearnerRecords = slices.DeleteFunc(membership.LearnerRecords, func(record LearnerRecord) bool { return dropped(record.Peer.ID) })
	if storage, ok := n.storage.(membershipStorage); ok {
		if err := storage.SaveMembership(membership); err != nil {
			return err
		}
	}
	n.learnerRecords = membership.LearnerRecords
	n.peers = slices.DeleteFunc(n.peers, dropped)
	for _, id := range ids {
		delete(n.peerAddresses, id)
		delete(n.peerRoles, id)
		delete(n.leaderAddresses, id)
		delete(n.nextIndex, id)
		delete(n.matchIndex, id)
		delete(n.replicationAckTerm, id)
		delete(n.replicationLocks, id)
		delete(n.peerContact, id)
		delete(n.readAck, id)
	}
	return nil
}

// restorePeersLocked drops local peers missing from a snapshot's peer list:
// members removed by entries the snapshot replaced. Voters are kept, and a
// snapshot without the list (older format) changes nothing.
func (n *Node) restorePeersLocked(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	var kept []string
	if err := json.Unmarshal(data, &kept); err != nil {
		return fmt.Errorf("decode snapshot peers: %w", err)
	}
	var stale []string
	for _, id := range n.peers {
		if !slices.Contains(kept, id) && !configurationContains(n.voterConfiguration, id) && !configurationContains(n.committedVoterConfiguration, id) {
			stale = append(stale, id)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	if err := n.dropPeersLocked(stale); err != nil {
		return fmt.Errorf("persist snapshot peers: %w", err)
	}
	n.logEventLocked("snapshot_dropped_peers", "peers", stale)
	return nil
}

// RestoreSnapshotPeers applies a recovered snapshot's peer list before Raft
// starts, covering a crash between saving an installed snapshot and applying it.
func (n *Node) RestoreSnapshotPeers(data []byte, index uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.persistedMembershipIsNewerLocked(index) {
		return nil
	}
	return n.restorePeersLocked(data)
}

// persistedMembershipIsNewerLocked reports whether this node applied a
// membership change after the snapshot at index. The applied index is saved
// after every membership change, so past the snapshot the saved membership
// already holds the snapshot's members and every later change; replaying the
// snapshot would undo learner additions and removals made since.
func (n *Node) persistedMembershipIsNewerLocked(index uint64) bool {
	return n.lastApplied > index
}
