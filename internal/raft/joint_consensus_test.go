package raft

import (
	"context"
	"testing"
	"time"
)

type jointVoteTransport map[string]bool

func (tr jointVoteTransport) RequestVote(_ context.Context, peer string, request RequestVoteRequest) (RequestVoteResponse, error) {
	if request.PreVote {
		return RequestVoteResponse{Term: request.Term - 1, VoteGranted: true}, nil
	}
	return RequestVoteResponse{Term: request.Term, VoteGranted: tr[peer]}, nil
}

func (jointVoteTransport) AppendEntries(_ context.Context, _ string, request AppendEntriesRequest) (AppendEntriesResponse, error) {
	return AppendEntriesResponse{Term: request.Term, Success: true}, nil
}

func (jointVoteTransport) InstallSnapshot(_ context.Context, _ string, request InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	return InstallSnapshotResponse{Term: request.Term}, nil
}

func TestJointConfigurationRequiresBothQuorumsForCommit(t *testing.T) {
	node := newTestNode(t, "a", []string{"b", "c", "d", "e"})
	node.mu.Lock()
	node.currentTerm = 1
	node.state = StateLeader
	node.committedVoterConfiguration = VoterConfiguration{OldVoters: []string{"a", "b", "c"}}
	node.voterConfiguration = node.committedVoterConfiguration.Clone()
	node.mu.Unlock()

	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"a", "b", "c"},
		NewVoters: []string{"c", "d", "e"},
		Joint:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	jointEntry, err := node.appendEntry(joint)
	if err != nil {
		t.Fatal(err)
	}
	if !node.MembershipProgress().IsLeader || !node.voterConfiguration.Joint {
		t.Fatal("joint config did not become active when appended")
	}
	dataEntry, err := node.appendEntry(Command{Type: CommandPut, Key: "k", Value: "v"})
	if err != nil {
		t.Fatal(err)
	}

	node.mu.Lock()
	node.matchIndex["b"] = dataEntry.Index // old set has a+b; new set has only c? no new acknowledgement.
	node.matchIndex["c"] = 0
	node.advanceCommitIndexLocked()
	if node.commitIndex != 0 {
		node.mu.Unlock()
		t.Fatalf("old-only quorum committed index %d", node.commitIndex)
	}
	node.matchIndex["d"] = dataEntry.Index
	node.matchIndex["e"] = dataEntry.Index // new set has d+e; both sets now have a majority.
	node.advanceCommitIndexLocked()
	if node.commitIndex != dataEntry.Index {
		node.mu.Unlock()
		t.Fatalf("joint quorum did not commit entry: %d", node.commitIndex)
	}

	if err := node.applyVoterConfigurationLocked(jointEntry); err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	stable, err := configurationCommand(CommandFinalizeConfiguration, VoterConfiguration{OldVoters: []string{"c", "d", "e"}})
	if err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	finalEntry, err := node.appendEntryLocked(stable)
	if err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	if !node.voterConfiguration.Joint {
		node.mu.Unlock()
		t.Fatal("final config became active before commit/application")
	}
	if err := node.applyVoterConfigurationLocked(finalEntry); err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	if node.voterConfiguration.Joint || !sameVoterSet(node.voterConfiguration.OldVoters, []string{"c", "d", "e"}) {
		node.mu.Unlock()
		t.Fatalf("final active config = %+v", node.voterConfiguration)
	}
	if node.selfRole != MemberLearner || configurationContains(node.voterConfiguration, node.id) {
		node.mu.Unlock()
		t.Fatalf("removed node should no longer be a voter: role=%s config=%+v", node.selfRole, node.voterConfiguration)
	}
	node.mu.Unlock()
}

func TestJointElectionRequiresBothVoterSets(t *testing.T) {
	configuration := VoterConfiguration{
		OldVoters: []string{"a", "b", "c"},
		NewVoters: []string{"a", "b", "c", "d", "e"},
		Joint:     true,
	}
	for _, test := range []struct {
		name       string
		votes      jointVoteTransport
		wantLeader bool
	}{
		{name: "new majority without old majority", votes: jointVoteTransport{"a": true, "d": true}, wantLeader: false},
		{name: "both majorities", votes: jointVoteTransport{"a": true, "b": true}, wantLeader: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			node, err := NewNodeWithRaftTransportMembership("e", MemberLearner, []Peer{
				{ID: "a", Address: "a", Role: MemberVoter},
				{ID: "b", Address: "b", Role: MemberVoter},
				{ID: "c", Address: "c", Role: MemberVoter},
				{ID: "d", Address: "d", Role: MemberLearner},
			}, &memoryStorage{}, test.votes, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
			if err != nil {
				t.Fatal(err)
			}
			node.mu.Lock()
			node.voterConfiguration = configuration.Clone()
			node.committedVoterConfiguration = configuration.Clone()
			node.mu.Unlock()
			node.runElection(context.Background())
			if got := node.State() == StateLeader; got != test.wantLeader {
				t.Fatalf("leader=%t, want %t (state=%s)", got, test.wantLeader, node.State())
			}
		})
	}
}

func TestNewLeaderNoopCommitsInterruptedJointConfiguration(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	candidate := cluster.Node("node1")
	candidate.mu.Lock()
	candidate.currentTerm = 1
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"node1", "node2", "node3"},
		NewVoters: []string{"node1", "node2"},
		Joint:     true,
	})
	if err != nil {
		candidate.mu.Unlock()
		t.Fatal(err)
	}
	if _, err := candidate.appendEntryLocked(joint); err != nil {
		candidate.mu.Unlock()
		t.Fatal(err)
	}
	final, err := configurationCommand(CommandFinalizeConfiguration, VoterConfiguration{
		OldVoters: []string{"node1", "node2"},
	})
	if err != nil {
		candidate.mu.Unlock()
		t.Fatal(err)
	}
	if _, err := candidate.appendEntryLocked(final); err != nil {
		candidate.mu.Unlock()
		t.Fatal(err)
	}
	candidate.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	candidate.runElection(ctx)
	if candidate.State() != StateLeader {
		t.Fatalf("candidate did not become leader: state=%s", candidate.State())
	}
	entries := candidate.LogEntries()
	if len(entries) != 3 || entries[2].Command.Type != CommandNoop || entries[2].Term != candidate.CurrentTerm() {
		t.Fatalf("new leader log does not end with a current-term no-op: %+v", entries)
	}
	waitForApplied(t, candidate, 3)
	if config := candidate.Membership().Configuration; config.Joint || !sameVoterSet(config.OldVoters, []string{"node1", "node2"}) {
		t.Fatalf("interrupted joint configuration was not finalized: %+v", config)
	}

	candidate.replicateToAll(ctx)
	follower := cluster.Node("node2")
	waitForApplied(t, follower, 3)
	if config := follower.Membership().Configuration; config.Joint || !sameVoterSet(config.OldVoters, []string{"node1", "node2"}) {
		t.Fatalf("follower did not apply recovered configuration: %+v", config)
	}
}

func TestFollowerRecomputesJointConfigWithPendingLearnerRegistration(t *testing.T) {
	follower := newTestNode(t, "node1", []string{"node2", "node3"})
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"node1", "node2", "node3"},
		NewVoters: []string{"node1", "node2", "node3", "node4"},
		Joint:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	response := follower.HandleAppendEntries(AppendEntriesRequest{
		Term: 1, LeaderID: "node2", PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []LogEntry{
			{Index: 1, Term: 1, Command: Command{Type: CommandAddLearner, Key: "node4", Value: "localhost:8084"}},
			{Index: 2, Term: 1, Command: joint},
		},
	})
	if !response.Success {
		t.Fatalf("append response = %+v", response)
	}
	configuration := follower.MembershipProgress()
	if configuration.IsLeader {
		t.Fatal("follower became leader")
	}
	follower.mu.RLock()
	active := follower.voterConfiguration.Clone()
	follower.mu.RUnlock()
	if !active.Joint || !sameVoterSet(active.NewVoters, []string{"node1", "node2", "node3", "node4"}) {
		t.Fatalf("follower active configuration = %+v", active)
	}
}

func TestJointConfigurationRevertsWhenUncommittedSuffixIsReplaced(t *testing.T) {
	node := newTestNode(t, "a", []string{"b", "c", "d"})
	node.mu.Lock()
	node.currentTerm = 1
	node.state = StateLeader
	node.committedVoterConfiguration = VoterConfiguration{OldVoters: []string{"a", "b", "c"}}
	node.voterConfiguration = node.committedVoterConfiguration.Clone()
	node.mu.Unlock()
	command, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"a", "b", "c"}, NewVoters: []string{"a", "b", "c", "d"}, Joint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	entry, err := node.appendEntry(command)
	if err != nil {
		t.Fatal(err)
	}
	if !node.voterConfiguration.Joint {
		t.Fatal("joint configuration not active")
	}
	request := AppendEntriesRequest{
		Term: 2, LeaderID: "b", PrevLogIndex: entry.Index - 1, PrevLogTerm: 0,
		Entries: []LogEntry{{Index: entry.Index, Term: 2, Command: Command{Type: CommandPut, Key: "replacement", Value: "yes"}}},
	}
	if response := node.HandleAppendEntries(request); !response.Success {
		t.Fatalf("replacement AppendEntries failed: %+v", response)
	}
	if node.voterConfiguration.Joint {
		t.Fatal("overwritten uncommitted joint config remained active")
	}
}
