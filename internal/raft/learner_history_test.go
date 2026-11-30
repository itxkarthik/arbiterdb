package raft

import (
	"encoding/json"
	"testing"
)

// node5 bootstraps with node4 as a voter (node4 was promoted earlier), then
// receives node4's original learner record. That record is history, not a
// conflict, by both the log path and the snapshot path (#16).
func TestHistoricalLearnerRecordForPromotedVoter(t *testing.T) {
	newNode5 := func(t *testing.T) *Node {
		peers := []Peer{
			{ID: "node1", Address: "127.0.0.1:8081", Role: MemberVoter},
			{ID: "node2", Address: "127.0.0.1:8082", Role: MemberVoter},
			{ID: "node3", Address: "127.0.0.1:8083", Role: MemberVoter},
			{ID: "node4", Address: "127.0.0.1:8084", Role: MemberVoter},
		}
		node, err := NewNodeWithRaftTransportMembership("node5", MemberLearner, peers, &memoryStorage{}, nil, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
		if err != nil {
			t.Fatal(err)
		}
		return node
	}
	record := LearnerRecord{Index: 4, Peer: Peer{ID: "node4", Address: "127.0.0.1:8084", Role: MemberLearner}}

	t.Run("log replay", func(t *testing.T) {
		node := newNode5(t)
		node.mu.Lock()
		err := node.applyLearnerLocked(record)
		role := node.peerRoles["node4"]
		node.mu.Unlock()
		if err != nil {
			t.Fatalf("applying node4's historical learner record: %v", err)
		}
		if role != MemberVoter {
			t.Fatalf("node4 role = %s, want voter", role)
		}
	})
	t.Run("snapshot", func(t *testing.T) {
		node := newNode5(t)
		data, err := json.Marshal([]LearnerRecord{record})
		if err != nil {
			t.Fatal(err)
		}
		if err := node.RestoreSnapshotLearners(data, 10); err != nil {
			t.Fatalf("restoring snapshot with node4's historical learner record: %v", err)
		}
		node.mu.RLock()
		role := node.peerRoles["node4"]
		node.mu.RUnlock()
		if role != MemberVoter {
			t.Fatalf("node4 role = %s, want voter", role)
		}
	})
	t.Run("address conflict still rejected", func(t *testing.T) {
		node := newNode5(t)
		node.mu.Lock()
		err := node.applyLearnerLocked(LearnerRecord{Index: 4, Peer: Peer{ID: "node4", Address: "127.0.0.1:9999", Role: MemberLearner}})
		node.mu.Unlock()
		if err == nil {
			t.Fatal("learner record with a different address for a voter was accepted")
		}
	})
}

// A node bootstrapped after node4's promotion must accept the log entries that
// performed it (learner record, joint and final configuration) through the
// real AppendEntries and apply path, not only the learner record.
func TestNodeBootstrappedAfterPromotionReplaysItsLog(t *testing.T) {
	peers := []Peer{
		{ID: "node1", Address: "127.0.0.1:8081", Role: MemberVoter},
		{ID: "node2", Address: "127.0.0.1:8082", Role: MemberVoter},
		{ID: "node3", Address: "127.0.0.1:8083", Role: MemberVoter},
		{ID: "node4", Address: "127.0.0.1:8084", Role: MemberVoter},
	}
	node, err := NewNodeWithRaftTransportMembership("node5", MemberLearner, peers, &memoryStorage{}, nil, make(chan ApplyMsg, 8), make(chan AppliedMsg, 8))
	if err != nil {
		t.Fatal(err)
	}
	startTestApplication(t, node, &recordingStateMachine{})
	oldVoters := []string{"node1", "node2", "node3"}
	newVoters := []string{"node1", "node2", "node3", "node4"}
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{Joint: true, OldVoters: oldVoters, NewVoters: newVoters})
	if err != nil {
		t.Fatal(err)
	}
	final, err := configurationCommand(CommandFinalizeConfiguration, VoterConfiguration{OldVoters: newVoters})
	if err != nil {
		t.Fatal(err)
	}
	resp := node.HandleAppendEntries(AppendEntriesRequest{Term: 1, LeaderID: "node1", LeaderCommit: 3, Entries: []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandAddLearner, Key: "node4", Value: "127.0.0.1:8084"}},
		{Index: 2, Term: 1, Command: joint},
		{Index: 3, Term: 1, Command: final},
	}})
	if !resp.Success {
		t.Fatal("node rejected the log entries of the earlier promotion")
	}
	waitForApplied(t, node, 3)
	if err := node.LastApplyError(); err != nil {
		t.Fatalf("applying the promotion entries: %v", err)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if got := node.committedVoterConfiguration; got.Joint || got.Index != 3 || !sameVoterSet(got.OldVoters, newVoters) {
		t.Fatalf("committed configuration = %+v, want stable %v at index 3", got, newVoters)
	}
}
