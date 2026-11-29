package raft

import (
	"testing"
	"time"
)

// An entry delivered to the state machine just before a snapshot install
// covers it must not stop the apply loop (issue #2).
func TestApplyLoopSkipsEntryCoveredByConcurrentSnapshotInstall(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	node.mu.Lock()
	for i := uint64(1); i <= 4; i++ {
		node.log = append(node.log, LogEntry{Index: i, Term: 1, Command: Command{Type: CommandPut, Key: "k", Value: "v"}})
	}
	node.commitIndex = 4
	node.notifyProgressLocked()
	node.mu.Unlock()

	go node.runApplyLoop(t.Context())

	first := receiveApply(t, node)
	if first.Index != 1 {
		t.Fatalf("first ApplyMsg index = %d, want 1", first.Index)
	}
	// Simulate HandleInstallSnapshot finishing at index 3 while entry 1 is in flight.
	node.mu.Lock()
	node.log = append([]LogEntry(nil), node.log[3:]...)
	node.lastIncludedIndex, node.lastIncludedTerm = 3, 1
	node.lastApplied = 3
	node.notifyProgressLocked()
	node.mu.Unlock()
	node.appliedCh <- AppliedMsg{Index: first.Index, Term: first.Term}

	next := receiveApply(t, node)
	if next.Index != 4 {
		t.Fatalf("next ApplyMsg index = %d, want 4", next.Index)
	}
	node.appliedCh <- AppliedMsg{Index: next.Index, Term: next.Term}
	waitForApplied(t, node, 4)
	if err := node.LastApplyError(); err != nil {
		t.Fatalf("LastApplyError() = %v, want nil", err)
	}
}

func receiveApply(t *testing.T, node *Node) ApplyMsg {
	t.Helper()
	select {
	case msg := <-node.applyCh:
		return msg
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ApplyMsg")
		return ApplyMsg{}
	}
}
