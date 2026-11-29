package raft

import (
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// A term change while the state machine restores a snapshot must not leave
// Raft's log metadata behind the restored state (issue #3).
func TestInstallSnapshotCompletesWhenTermChangesDuringRestore(t *testing.T) {
	node := newTestNode(t, "node2", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	applies := make(chan SnapshotApplyMsg, 1)
	node.SetSnapshotStore(store)
	node.SetSnapshotApplyChannel(applies)
	node.mu.Lock()
	node.currentTerm = 2
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
		{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "b", Value: "2"}},
	}
	node.mu.Unlock()

	go func() {
		message := <-applies
		// A higher-term vote request arrives while the restore is running.
		node.HandleRequestVote(RequestVoteRequest{Term: 3, CandidateID: "node3", LastLogIndex: 9, LastLogTerm: 3})
		message.Result <- nil
	}()

	response, err := node.HandleInstallSnapshot(t.Context(), InstallSnapshotRequest{
		Term:              2,
		LeaderID:          "node1",
		LastIncludedIndex: 5,
		LastIncludedTerm:  2,
		Data:              []byte("state-through-5"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Term != 3 {
		t.Fatalf("response term = %d, want 3", response.Term)
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.lastIncludedIndex != 5 || node.lastApplied != 5 || node.commitIndex != 5 {
		t.Fatalf("metadata not advanced: included=%d applied=%d commit=%d, want 5",
			node.lastIncludedIndex, node.lastApplied, node.commitIndex)
	}
	if len(node.log) != 0 {
		t.Fatalf("log = %+v, want compacted", node.log)
	}
	if node.leaderID == "node1" {
		t.Fatal("stale-term sender recorded as leader after the term advanced")
	}
}
