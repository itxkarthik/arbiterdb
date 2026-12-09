package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A leader cut off by a partition still believes it leads while the majority
// elects a new one and acknowledges writes. It must not serve a read, or the
// read could miss those writes (#19).
func TestDeposedLeaderCannotServeLinearizableRead(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	oldLeader := electTestLeader(t, cluster, "node1")
	cluster.SetOnline("node1", false)
	newLeader := electTestLeader(t, cluster, "node2")
	proposeTestCommand(t, newLeader, Command{Type: CommandPut, Key: "k", Value: "new"})

	if oldLeader.State() != StateLeader {
		t.Fatal("test setup: the isolated node should still believe it is leader")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if _, err := oldLeader.LinearizableRead(ctx); err == nil {
		t.Fatal("deposed leader served a linearizable read")
	}

	readCtx, readCancel := context.WithTimeout(t.Context(), time.Second)
	defer readCancel()
	index, err := newLeader.LinearizableRead(readCtx)
	if err != nil {
		t.Fatalf("current leader read: %v", err)
	}
	if index != newLeader.CommitIndex() || newLeader.LastApplied() < index {
		t.Fatalf("read index %d, commit %d, applied %d", index, newLeader.CommitIndex(), newLeader.LastApplied())
	}
}

// Before its term's no-op commits, a new leader's commit index may lag what an
// earlier leader acknowledged, so it refuses reads.
func TestLeaderWithoutCurrentTermCommitIsNotReady(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil { // no term no-op yet
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if _, err := node.LinearizableRead(ctx); !errors.Is(err, ErrLeaderNotReady) {
		t.Fatalf("read error = %v, want ErrLeaderNotReady", err)
	}
}
