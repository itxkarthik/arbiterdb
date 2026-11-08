package raft

import (
	"errors"
	"testing"
)

func TestVoterConfigurationValidation(t *testing.T) {
	valid := []VoterConfiguration{
		{OldVoters: []string{"node1"}},
		{OldVoters: []string{"node1", "node2"}, NewVoters: []string{"node2", "node3"}, Joint: true},
	}
	for _, config := range valid {
		if err := config.Validate(); err != nil {
			t.Fatalf("valid config %+v: %v", config, err)
		}
	}
	invalid := []VoterConfiguration{
		{},
		{OldVoters: []string{"node1"}, Joint: true},
		{OldVoters: []string{"node1"}, NewVoters: []string{"node2"}},
		{OldVoters: []string{"node1", "node1"}},
		{OldVoters: []string{""}},
		{OldVoters: []string{"node1"}, NewVoters: []string{"node2", "node2"}, Joint: true},
	}
	for _, config := range invalid {
		if err := config.Validate(); !errors.Is(err, ErrInvalidConfiguration) {
			t.Fatalf("config %+v error = %v", config, err)
		}
	}
}

func TestVoterConfigurationJointQuorumRequiresBothMajorities(t *testing.T) {
	config := VoterConfiguration{
		OldVoters: []string{"a", "b", "c"},
		NewVoters: []string{"c", "d", "e"},
		Joint:     true,
	}
	cases := []struct {
		name string
		acks map[string]bool
		want bool
	}{
		{"old majority only", map[string]bool{"a": true, "b": true}, false},
		{"new majority only", map[string]bool{"d": true, "e": true}, false},
		{"both majorities", map[string]bool{"a": true, "b": true, "d": true, "e": true}, true},
		{"overlapping node counts both", map[string]bool{"a": true, "c": true, "d": true}, true},
		{"only overlap is not enough", map[string]bool{"c": true}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := config.HasQuorum(tc.acks); got != tc.want {
				t.Fatalf("HasQuorum=%t, want %t", got, tc.want)
			}
		})
	}
}

func TestBootstrapVoterConfigurationExcludesLearners(t *testing.T) {
	node, err := NewNodeWithRaftTransportMembership("node1", MemberVoter, []Peer{
		{ID: "node2", Address: "node2", Role: MemberVoter},
		{ID: "node3", Address: "node3", Role: MemberLearner},
	}, &memoryStorage{}, nil, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
	if err != nil {
		t.Fatal(err)
	}
	config := node.Membership().Configuration
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(config.OldVoters) != 2 || config.OldVoters[0] != "node1" || config.OldVoters[1] != "node2" {
		t.Fatalf("bootstrap voters = %v", config.OldVoters)
	}
}

func TestVoterConfigurationPersistsWithMembership(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, err = NewNodeWithRaftTransportMembership("node1", MemberVoter, []Peer{
		{ID: "node2", Address: "node2", Role: MemberVoter},
	}, storage, nil, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := NewNodeWithRaftTransportMembership("node1", MemberVoter, []Peer{
		{ID: "node2", Address: "node2", Role: MemberVoter},
	}, storage, nil, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
	if err != nil {
		t.Fatal(err)
	}
	got := restarted.Membership().Configuration
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(got.OldVoters) != 2 || got.OldVoters[0] != "node1" || got.OldVoters[1] != "node2" || got.Joint {
		t.Fatalf("persisted config = %+v", got)
	}
}
