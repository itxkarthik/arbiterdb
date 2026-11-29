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

// slowVoterTransport grants every vote except node3's, which never answers.
type slowVoterTransport struct{ *promotionTransport }

func (slowVoterTransport) RequestVote(ctx context.Context, peer string, request RequestVoteRequest) (RequestVoteResponse, error) {
	if peer == "node3" {
		<-ctx.Done()
		return RequestVoteResponse{}, ctx.Err()
	}
	return RequestVoteResponse{Term: request.Term, VoteGranted: true}, nil
}

// Winning before a slow peer answers ends runElection on its vote timeout;
// the inherited joint configuration must still be finalized (PR #32 review).
func TestLeaderFinalizesJointConfigurationWhenAVoterIsSlow(t *testing.T) {
	node := newTestNodeWithRaftTransport(t, "node1", []string{"node2", "node3"}, slowVoterTransport{&promotionTransport{}})
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"node1", "node2", "node3"},
		NewVoters: []string{"node1", "node2"},
		Joint:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	node.currentTerm = 1
	entry, err := node.appendEntryLocked(joint)
	if err == nil {
		err = node.applyVoterConfigurationLocked(entry)
	}
	node.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	startTestApplication(t, node, noopStateMachine{})

	node.runElection(t.Context())
	if node.State() != StateLeader {
		t.Fatalf("state = %s, want leader", node.State())
	}
	deadline := time.Now().Add(3 * time.Second)
	for node.Membership().Configuration.Joint && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if config := node.Membership().Configuration; config.Joint || !sameVoterSet(config.OldVoters, []string{"node1", "node2"}) {
		t.Fatalf("joint configuration not finalized after slow-voter election: %+v", config)
	}
}
