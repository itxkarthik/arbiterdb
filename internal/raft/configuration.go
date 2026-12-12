package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

// ErrInvalidConfiguration reports a voter configuration that breaks its rules.
var ErrInvalidConfiguration = errors.New("invalid voter configuration")

// VoterConfiguration is either stable (OldVoters only) or joint (both sets).
// Node IDs are used here; network addresses remain in the peer directory.
type VoterConfiguration struct {
	OldVoters []string `json:"old_voters"`
	NewVoters []string `json:"new_voters,omitempty"`
	Joint     bool     `json:"joint,omitempty"`
	Index     uint64   `json:"index,omitempty"`
}

func bootstrapVoterConfiguration(id string, selfRole MemberRole, addresses map[string]string, roles map[string]MemberRole) VoterConfiguration {
	voters := make([]string, 0, len(addresses)+1)
	if normalizeMemberRole(selfRole) == MemberVoter {
		voters = append(voters, id)
	}
	for peerID := range addresses {
		if normalizeMemberRole(roles[peerID]) == MemberVoter {
			voters = append(voters, peerID)
		}
	}
	sort.Strings(voters)
	return VoterConfiguration{OldVoters: voters}
}

// Clone returns a deep copy of c.
func (c VoterConfiguration) Clone() VoterConfiguration {
	return VoterConfiguration{
		OldVoters: append([]string(nil), c.OldVoters...),
		NewVoters: append([]string(nil), c.NewVoters...),
		Joint:     c.Joint,
		Index:     c.Index,
	}
}

// Validate reports whether c is a well-formed stable or joint configuration.
func (c VoterConfiguration) Validate() error {
	if len(c.OldVoters) == 0 {
		return fmt.Errorf("%w: old voter set cannot be empty", ErrInvalidConfiguration)
	}
	if c.Joint && len(c.NewVoters) == 0 {
		return fmt.Errorf("%w: joint configuration requires a new voter set", ErrInvalidConfiguration)
	}
	if !c.Joint && len(c.NewVoters) != 0 {
		return fmt.Errorf("%w: stable configuration cannot contain a new voter set", ErrInvalidConfiguration)
	}
	if err := validateVoterIDs(c.OldVoters); err != nil {
		return fmt.Errorf("%w: old set: %v", ErrInvalidConfiguration, err)
	}
	if err := validateVoterIDs(c.NewVoters); err != nil {
		return fmt.Errorf("%w: new set: %v", ErrInvalidConfiguration, err)
	}
	return nil
}

func validateVoterIDs(ids []string) error {
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			return errors.New("voter ID cannot be empty")
		}
		if _, exists := seen[id]; exists {
			return fmt.Errorf("duplicate voter ID %q", id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

// HasQuorum checks acknowledgements against one stable set, or independently
// against both sets during joint consensus.
func (c VoterConfiguration) HasQuorum(acknowledged map[string]bool) bool {
	if c.Validate() != nil || !hasSetQuorum(c.OldVoters, acknowledged) {
		return false
	}
	return !c.Joint || hasSetQuorum(c.NewVoters, acknowledged)
}

func hasSetQuorum(voters []string, acknowledged map[string]bool) bool {
	votes := 0
	for _, id := range voters {
		if acknowledged[id] {
			votes++
		}
	}
	return votes >= majorityFor(len(voters))
}

func configurationCommand(commandType CommandType, configuration VoterConfiguration) (Command, error) {
	if err := configuration.Validate(); err != nil {
		return Command{}, err
	}
	value, err := json.Marshal(configuration)
	if err != nil {
		return Command{}, fmt.Errorf("encode voter configuration: %w", err)
	}
	command := Command{Type: commandType, Value: string(value)}
	if err := command.Validate(); err != nil {
		return Command{}, err
	}
	return command, nil
}

func decodeConfigurationCommand(command Command) (VoterConfiguration, error) {
	if command.Type != CommandBeginJointConfiguration && command.Type != CommandFinalizeConfiguration {
		return VoterConfiguration{}, fmt.Errorf("not a voter configuration command")
	}
	var configuration VoterConfiguration
	if err := json.Unmarshal([]byte(command.Value), &configuration); err != nil {
		return VoterConfiguration{}, fmt.Errorf("decode voter configuration: %w", err)
	}
	if err := command.Validate(); err != nil {
		return VoterConfiguration{}, err
	}
	return configuration, nil
}

func (n *Node) validateConfigurationTransitionLocked(command Command, current VoterConfiguration, entryIndex uint64) (VoterConfiguration, error) {
	configuration, err := decodeConfigurationCommand(command)
	if err != nil {
		return VoterConfiguration{}, err
	}
	switch command.Type {
	case CommandBeginJointConfiguration:
		// Index 0 is a bootstrap set the log never recorded. A node started after a
		// promotion already lists the promoted voter there, so the log's earlier
		// changes cannot start from it; the leader's log is authoritative.
		if current.Index != 0 && (current.Joint || !sameVoterSet(configuration.OldVoters, current.OldVoters)) {
			return VoterConfiguration{}, fmt.Errorf("%w: joint configuration does not start from the active stable voter set", ErrInvalidConfiguration)
		}
		if sameVoterSet(configuration.OldVoters, configuration.NewVoters) {
			return VoterConfiguration{}, fmt.Errorf("%w: joint configuration has no membership change", ErrInvalidConfiguration)
		}
		for _, id := range configuration.NewVoters {
			if id != n.id && !n.hasPeerAddressBeforeLocked(id, entryIndex) {
				return VoterConfiguration{}, fmt.Errorf("%w: new voter %q has no configured peer address", ErrInvalidConfiguration, id)
			}
		}
		return configuration, nil
	case CommandFinalizeConfiguration:
		if !current.Joint || !sameVoterSet(configuration.OldVoters, current.NewVoters) {
			return VoterConfiguration{}, fmt.Errorf("%w: stable configuration does not match active joint new voter set", ErrInvalidConfiguration)
		}
		for _, id := range configuration.OldVoters {
			if id != n.id && !n.hasPeerAddressBeforeLocked(id, entryIndex) {
				return VoterConfiguration{}, fmt.Errorf("%w: final voter %q has no configured peer address", ErrInvalidConfiguration, id)
			}
		}
		return configuration, nil
	default:
		return VoterConfiguration{}, ErrInvalidConfiguration
	}
}

// recomputeVoterConfigurationLocked rebuilds the active configuration from
// the committed one plus the log. A Finalize counts as done once committed,
// and also when a Begin follows it in the log: a leader appends that Begin
// only after the Finalize commits (appendEntryLocked rejects it while the
// active set is joint), yet a follower can receive both, or restart, before
// its own commit index reaches the Finalize (#36).
func (n *Node) recomputeVoterConfigurationLocked() error {
	committedThrough := n.commitIndex
	for _, entry := range n.log {
		if entry.Command.Type == CommandBeginJointConfiguration {
			committedThrough = max(committedThrough, entry.Index)
		}
	}
	active := n.committedVoterConfiguration.Clone()
	finalSeen := false
	for _, entry := range n.log {
		if entry.Index <= n.committedVoterConfiguration.Index {
			continue
		}
		switch entry.Command.Type {
		case CommandBeginJointConfiguration:
			if finalSeen {
				return fmt.Errorf("%w: configuration entry follows an uncommitted final configuration", ErrInvalidConfiguration)
			}
			configuration, err := n.validateConfigurationTransitionLocked(entry.Command, active, entry.Index)
			if err != nil {
				return fmt.Errorf("configuration at log index %d: %w", entry.Index, err)
			}
			configuration.Index = entry.Index
			active = configuration
		case CommandFinalizeConfiguration:
			if finalSeen {
				return fmt.Errorf("%w: multiple uncommitted final configurations", ErrInvalidConfiguration)
			}
			configuration, err := n.validateConfigurationTransitionLocked(entry.Command, active, entry.Index)
			if err != nil {
				return fmt.Errorf("configuration at log index %d: %w", entry.Index, err)
			}
			if entry.Index <= committedThrough {
				configuration.Index = entry.Index
				active = configuration
				continue
			}
			finalSeen = true
		}
	}
	n.voterConfiguration = active
	return nil
}

func (n *Node) hasPeerAddressBeforeLocked(id string, entryIndex uint64) bool {
	if n.peerAddresses[id] != "" {
		return true
	}
	for _, entry := range n.log {
		if entry.Index >= entryIndex {
			break
		}
		if entry.Command.Type == CommandAddLearner && entry.Command.Key == id && validateLearner(Peer{ID: id, Address: entry.Command.Value, Role: MemberLearner}) == nil {
			return true
		}
	}
	return false
}

func sameConfigurationCommand(command Command, configuration VoterConfiguration) bool {
	decoded, err := decodeConfigurationCommand(command)
	if err != nil {
		return false
	}
	return decoded.Joint == configuration.Joint && sameVoterSet(decoded.OldVoters, configuration.OldVoters) && sameVoterSet(decoded.NewVoters, configuration.NewVoters)
}

func sameVoterSet(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	members := make(map[string]struct{}, len(left))
	for _, id := range left {
		members[id] = struct{}{}
	}
	for _, id := range right {
		if _, ok := members[id]; !ok {
			return false
		}
	}
	return true
}

func configurationContains(configuration VoterConfiguration, id string) bool {
	for _, voter := range configuration.OldVoters {
		if voter == id {
			return true
		}
	}
	if configuration.Joint {
		for _, voter := range configuration.NewVoters {
			if voter == id {
				return true
			}
		}
	}
	return false
}

func (n *Node) applyVoterConfigurationLocked(entry LogEntry) error {
	if entry.Index == n.committedVoterConfiguration.Index && sameConfigurationCommand(entry.Command, n.committedVoterConfiguration) {
		return n.recomputeVoterConfigurationLocked()
	}
	configuration, err := n.validateConfigurationTransitionLocked(entry.Command, n.committedVoterConfiguration, entry.Index)
	if err != nil {
		return fmt.Errorf("apply voter configuration at index %d: %w", entry.Index, err)
	}
	configuration.Index = entry.Index

	membership := n.membershipLocked()
	membership.Configuration = configuration.Clone()
	if !configuration.Joint {
		membership.SelfRole = MemberLearner
		if configurationContains(configuration, n.id) {
			membership.SelfRole = MemberVoter
		}
		for i := range membership.Peers {
			membership.Peers[i].Role = MemberLearner
			if configurationContains(configuration, membership.Peers[i].ID) {
				membership.Peers[i].Role = MemberVoter
			}
		}
	}
	if storage, ok := n.storage.(membershipStorage); ok {
		if err := storage.SaveMembership(membership); err != nil {
			return fmt.Errorf("persist voter configuration: %w", err)
		}
	}

	n.committedVoterConfiguration = configuration.Clone()
	if !configuration.Joint {
		n.selfRole = membership.SelfRole
		for _, peer := range membership.Peers {
			n.peerRoles[peer.ID] = peer.Role
		}
		// A leader that removed itself hands off once the new set is committed.
		if n.state == StateLeader && !configurationContains(configuration, n.id) {
			n.logEventLocked("leader_removed_step_down", "index", entry.Index)
			if err := n.becomeFollowerLocked(n.currentTerm); err != nil {
				return err
			}
		}
	}
	return n.recomputeVoterConfigurationLocked()
}
