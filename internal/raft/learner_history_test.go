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
