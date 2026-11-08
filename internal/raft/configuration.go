package raft

import (
	"errors"
	"fmt"
	"sort"
)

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

func (c VoterConfiguration) Clone() VoterConfiguration {
	return VoterConfiguration{
		OldVoters: append([]string(nil), c.OldVoters...),
		NewVoters: append([]string(nil), c.NewVoters...),
		Joint:     c.Joint,
		Index:     c.Index,
	}
}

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
