package raft

import (
	"context"
	"testing"
	"time"
)

// A leader that inherits a joint configuration with no final entry must
// finish the transition without an admin call (issue #6).
func TestNewLeaderFinalizesInheritedJointConfiguration(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	candidate := cluster.Node("node1")
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"node1", "node2", "node3"},
		NewVoters: []string{"node1", "node2"},
		Joint:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	candidate.mu.Lock()
	candidate.currentTerm = 1
	_, err = candidate.appendEntryLocked(joint)
	candidate.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	candidate.runElection(ctx)
	if candidate.State() != StateLeader {
		t.Fatalf("candidate did not become leader: state=%s", candidate.State())
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		config := candidate.Membership().Configuration
		if !config.Joint && sameVoterSet(config.OldVoters, []string{"node1", "node2"}) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if config := candidate.Membership().Configuration; config.Joint || !sameVoterSet(config.OldVoters, []string{"node1", "node2"}) {
		t.Fatalf("inherited joint configuration was not finalized: %+v", config)
	}

	var finals int
	for _, entry := range candidate.LogEntries() {
		if entry.Command.Type == CommandFinalizeConfiguration {
			finals++
		}
	}
	if finals != 1 {
		t.Fatalf("log holds %d finalize entries, want exactly 1", finals)
	}
}
