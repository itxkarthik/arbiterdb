package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// Errors from adding a learner.
var (
	ErrMemberConflict = errors.New("member identity or address already in use")
	ErrInvalidMember  = errors.New("invalid learner identity or address")
)

// LearnerRecord records the committed log position that introduced a learner.
// Snapshots retain only records represented by their included log prefix.
type LearnerRecord struct {
	Index uint64 `json:"index"`
	Peer  Peer   `json:"peer"`
}

func validateLearner(peer Peer) error {
	if strings.TrimSpace(peer.ID) == "" || strings.ContainsAny(peer.ID, " \t\r\n") {
		return fmt.Errorf("%w: ID must be nonempty and contain no whitespace", ErrInvalidMember)
	}
	host, port, err := net.SplitHostPort(peer.Address)
	if err != nil || strings.TrimSpace(host) == "" || strings.ContainsAny(host, " \t\r\n") {
		return fmt.Errorf("%w: address must be host:port", ErrInvalidMember)
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return fmt.Errorf("%w: address requires a valid port", ErrInvalidMember)
	}
	return nil
}

// AddLearner commits learner registration through the existing voter quorum.
// It does not promote the member or change election/commit quorum rules.
func (n *Node) AddLearner(ctx context.Context, peer Peer) error {
	if ctx == nil {
		return fmt.Errorf("membership context is required")
	}
	if err := validateLearner(peer); err != nil {
		return err
	}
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
	if err := n.checkLearnerLocked(peer); err != nil {
		n.mu.RUnlock()
		return err
	}
	existing := n.peerAddresses[peer.ID] == peer.Address && n.peerRoles[peer.ID] == MemberLearner
	n.mu.RUnlock()
	if existing {
		return nil
	}
	_, err := n.Propose(ctx, Command{Type: CommandAddLearner, Key: peer.ID, Value: peer.Address})
	return err
}

func (n *Node) checkLearnerLocked(peer Peer) error {
	if peer.ID == n.id {
		return fmt.Errorf("%w: cannot register self", ErrMemberConflict)
	}
	for _, id := range n.peers {
		if id == peer.ID && (n.peerAddresses[id] != peer.Address || n.peerRoles[id] != MemberLearner) {
			return fmt.Errorf("%w: member %s", ErrMemberConflict, id)
		}
		if id != peer.ID && n.peerAddresses[id] == peer.Address {
			return fmt.Errorf("%w: address %s", ErrMemberConflict, peer.Address)
		}
	}
	if n.leaderAddresses[n.id] == peer.Address {
		return fmt.Errorf("%w: local address", ErrMemberConflict)
	}
	return nil
}

func (n *Node) checkLearnerProposalLocked(peer Peer) error {
	if err := n.checkLearnerLocked(peer); err != nil {
		return err
	}
	// An earlier timed-out proposal can still commit. Do not permit a retry to
	// introduce a conflicting address/ID while that proposal is pending.
	for _, entry := range n.log {
		if entry.Index <= n.lastApplied || entry.Command.Type != CommandAddLearner {
			continue
		}
		c := entry.Command
		if (c.Key == peer.ID && c.Value != peer.Address) || (c.Key != peer.ID && c.Value == peer.Address) {
			return ErrMemberConflict
		}
	}
	return nil
}

func (n *Node) applyLearnerLocked(record LearnerRecord) error {
	peer := record.Peer
	peer.Role = MemberLearner
	if err := validateLearner(peer); err != nil {
		return err
	}
	for _, existing := range n.learnerRecords {
		if existing.Peer.ID == peer.ID {
			if existing.Peer.Address != peer.Address {
				return ErrMemberConflict
			}
			return nil
		}
	}
	// Records outlive promotion, so a node that already knows this member as a
	// voter at the same address (for example one bootstrapped after the
	// promotion) is seeing history: keep the record, leave the role alone.
	historical := (peer.ID == n.id && n.selfRole == MemberVoter) ||
		(peer.ID != n.id && n.peerRoles[peer.ID] == MemberVoter && n.peerAddresses[peer.ID] == peer.Address)
	switch {
	case historical:
	case peer.ID == n.id:
		if n.selfRole != MemberLearner {
			return ErrMemberConflict
		}
	default:
		if err := n.checkLearnerLocked(peer); err != nil {
			return err
		}
	}

	membership := n.membershipLocked()
	if peer.ID != n.id && n.peerAddresses[peer.ID] == "" {
		membership.Peers = append(membership.Peers, peer)
	}
	membership.LearnerRecords = append(membership.LearnerRecords, record)
	if storage, ok := n.storage.(membershipStorage); ok {
		if err := storage.SaveMembership(membership); err != nil {
			return fmt.Errorf("persist learner registration: %w", err)
		}
	}
	n.learnerRecords = membership.LearnerRecords
	if peer.ID == n.id || historical {
		return nil
	}
	if n.peerAddresses[peer.ID] == "" {
		n.peers = append(n.peers, peer.ID)
		n.peerAddresses[peer.ID] = peer.Address
		n.peerRoles[peer.ID] = MemberLearner
	}
	// A client address from configuration wins; the Raft address is only a
	// fallback for redirects.
	// shortcut: a learner added at runtime with split listeners redirects to its
	// Raft address until it is listed in the nodes' configs; carry a client
	// address in AddLearner if that matters.
	if n.leaderAddresses[peer.ID] == "" {
		n.leaderAddresses[peer.ID] = peer.Address
	}
	if n.state == StateLeader && n.replicationLocks[peer.ID] == nil {
		n.nextIndex[peer.ID] = n.lastLogIndexLocked() + 1
		n.matchIndex[peer.ID] = 0
		n.replicationLocks[peer.ID] = &peerReplicator{}
	}
	n.logEventLocked("learner_added", "member", peer.ID, "address", peer.Address, "index", record.Index)
	return nil
}

func (n *Node) learnerSnapshotLocked(index uint64) ([]byte, error) {
	records := make([]LearnerRecord, 0, len(n.learnerRecords))
	for _, record := range n.learnerRecords {
		if record.Index <= index {
			records = append(records, record)
		}
	}
	return json.Marshal(records)
}

func decodeLearnerRecords(data []byte, index uint64) ([]LearnerRecord, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var records []LearnerRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, fmt.Errorf("decode snapshot learners: %w", err)
	}
	ids, addresses := make(map[string]bool), make(map[string]bool)
	for _, record := range records {
		if record.Index == 0 || record.Index > index || record.Peer.Role != MemberLearner {
			return nil, fmt.Errorf("invalid snapshot learner record")
		}
		if err := validateLearner(record.Peer); err != nil {
			return nil, err
		}
		if ids[record.Peer.ID] || addresses[record.Peer.Address] {
			return nil, ErrMemberConflict
		}
		ids[record.Peer.ID], addresses[record.Peer.Address] = true, true
	}
	return records, nil
}

func (n *Node) restoreLearnersLocked(data []byte, index uint64) error {
	records, err := decodeLearnerRecords(data, index)
	if err != nil {
		return err
	}
	for _, record := range records {
		if err := n.applyLearnerLocked(record); err != nil {
			return err
		}
	}
	return nil
}

// RestoreSnapshotLearners is used before starting Raft on recovery. Voters and
// the local role remain controlled by the persisted bootstrap configuration.
func (n *Node) RestoreSnapshotLearners(data []byte, index uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.persistedMembershipIsNewerLocked(index) {
		return nil
	}
	return n.restoreLearnersLocked(data, index)
}
