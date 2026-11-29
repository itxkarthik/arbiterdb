package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A leader that steps down while a proposal waits must report a typed
// NotLeaderError naming the new leader, so the transport can redirect the
// client instead of returning codes.Internal (issue #7).
func TestProposeReturnsNotLeaderErrorWhenLeaderStepsDown(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})
	node.SetLeaderAddresses(map[string]string{"node2": "localhost:8081"})
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	proposeErr := make(chan error, 1)
	go func() {
		_, err := node.Propose(context.Background(), Command{RequestID: "r1", Type: CommandPut, Key: "k", Value: "v"})
		proposeErr <- err
	}()

	deadline := time.Now().Add(time.Second)
	for node.LastLogIndex() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	node.mu.Lock()
	if err := node.becomeFollowerLocked(node.currentTerm + 1); err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	node.leaderID = "node2"
	node.notifyProgressLocked()
	node.mu.Unlock()

	select {
	case err := <-proposeErr:
		var notLeader *NotLeaderError
		if !errors.As(err, &notLeader) {
			t.Fatalf("Propose() = %v (%T), want *NotLeaderError", err, err)
		}
		if notLeader.LeaderID != "node2" || notLeader.LeaderAddress != "localhost:8081" {
			t.Fatalf("NotLeaderError = %+v, want leader node2 at localhost:8081", notLeader)
		}
		if !errors.Is(err, ErrNotLeader) {
			t.Fatal("NotLeaderError no longer unwraps to ErrNotLeader")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Propose did not return after the leader stepped down")
	}
}
