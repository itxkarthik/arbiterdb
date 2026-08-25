package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

func electTestLeader(t *testing.T, cluster *testCluster, nodeID string) *Node {
	t.Helper()
	node := cluster.Node(nodeID)
	if node == nil {
		t.Fatalf("node %q does not exist", nodeID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	node.runElection(ctx)

	if node.State() != StateLeader {
		t.Fatalf("expected %q to become leader; state=%s term=%d", nodeID, node.State(), node.CurrentTerm())
	}

	return node
}

func proposeTestCommand(t *testing.T, leader *Node, command Command) LogEntry {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)

	defer cancel()

	entry, err := leader.Propose(ctx, command)
	if err != nil {
		t.Fatalf("failed to propose command: %v", err)
	}
	// Send updated commit index to followers
	leader.replicateToAll(ctx)
	return entry
}

func TestThreeNodeClusterElectsLeader(
	t *testing.T,
) {
	cluster := newTestCluster(t,
		"node1",
		"node2",
		"node3",
	)

	leader := electTestLeader(
		t,
		cluster,
		"node1",
	)

	if leader.CurrentTerm() != 1 {
		t.Fatalf(
			"expected leader term 1, got %d",
			leader.CurrentTerm(),
		)
	}

	for _, followerID := range []string{
		"node2",
		"node3",
	} {
		follower := cluster.Node(followerID)

		if follower.State() != StateFollower {
			t.Fatalf(
				"expected %s to be follower, got %s",
				followerID,
				follower.State(),
			)
		}

		if follower.CurrentTerm() != 1 {
			t.Fatalf(
				"expected %s term 1, got %d",
				followerID,
				follower.CurrentTerm(),
			)
		}

		if follower.VotedFor() != "node1" {
			t.Fatalf(
				"expected %s to vote for node1, got %q",
				followerID,
				follower.VotedFor(),
			)
		}
	}
}

func TestThreeNodeClusterReplicatesAndAppliesWrite(
	t *testing.T,
) {
	cluster := newTestCluster(t,
		"node1",
		"node2",
		"node3",
	)

	leader := electTestLeader(
		t,
		cluster,
		"node1",
	)

	entry := proposeTestCommand(
		t,
		leader,
		Command{
			Type:  CommandPut,
			Key:   "name",
			Value: "Karthik",
		},
	)

	for _, nodeID := range []string{
		"node1",
		"node2",
		"node3",
	} {
		node := cluster.Node(nodeID)

		entries := node.LogEntries()

		if len(entries) != 1 {
			t.Fatalf(
				"%s: expected 1 log entry, got %d",
				nodeID,
				len(entries),
			)
		}

		if entries[0] != entry {
			t.Fatalf(
				"%s: replicated entry mismatch: got %+v, want %+v",
				nodeID,
				entries[0],
				entry,
			)
		}

		if node.CommitIndex() != entry.Index {
			t.Fatalf(
				"%s: expected commit index %d, got %d",
				nodeID,
				entry.Index,
				node.CommitIndex(),
			)
		}

		waitForApplied(t, node, entry.Index)
		if node.LastApplied() != entry.Index {
			t.Fatalf(
				"%s: expected lastApplied %d, got %d",
				nodeID,
				entry.Index,
				node.LastApplied(),
			)
		}

		value, exists := cluster.Machine(nodeID).
			Get("name")

		if !exists {
			t.Fatalf(
				"%s: expected key to exist",
				nodeID,
			)
		}

		if value != "Karthik" {
			t.Fatalf(
				"%s: expected value %q, got %q",
				nodeID,
				"Karthik",
				value,
			)
		}
	}
}

func TestOfflineFollowerCatchesUp(
	t *testing.T,
) {
	cluster := newTestCluster(t,
		"node1",
		"node2",
		"node3",
	)

	leader := electTestLeader(
		t,
		cluster,
		"node1",
	)

	cluster.SetOnline("node3", false)

	proposeTestCommand(
		t,
		leader,
		Command{
			Type:  CommandPut,
			Key:   "x",
			Value: "10",
		},
	)

	proposeTestCommand(
		t,
		leader,
		Command{
			Type:  CommandPut,
			Key:   "y",
			Value: "20",
		},
	)

	if got := len(
		cluster.Node("node3").LogEntries(),
	); got != 0 {
		t.Fatalf(
			"offline node3 unexpectedly received %d entries",
			got,
		)
	}

	cluster.SetOnline("node3", true)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	leader.replicateToPeer(ctx, "node3")

	node3 := cluster.Node("node3")
	waitForApplied(t, node3, 2)

	if len(node3.LogEntries()) != 2 {
		t.Fatalf(
			"expected node3 to catch up to 2 entries, got %d",
			len(node3.LogEntries()),
		)
	}

	if node3.CommitIndex() != 2 {
		t.Fatalf(
			"expected node3 commit index 2, got %d",
			node3.CommitIndex(),
		)
	}

	if node3.LastApplied() != 2 {
		t.Fatalf(
			"expected node3 lastApplied 2, got %d",
			node3.LastApplied(),
		)
	}

	x, xExists := cluster.Machine("node3").Get("x")
	y, yExists := cluster.Machine("node3").Get("y")

	if !xExists || x != "10" {
		t.Fatalf(
			"expected node3 x=%q, got %q, exists=%v",
			"10",
			x,
			xExists,
		)
	}

	if !yExists || y != "20" {
		t.Fatalf(
			"expected node3 y=%q, got %q, exists=%v",
			"20",
			y,
			yExists,
		)
	}
}

func TestFollowerCatchesUpThroughSnapshotAndTailReplication(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")
	cluster.SetOnline("node3", false)

	proposeTestCommand(t, leader, Command{Type: CommandPut, Key: "one", Value: "1"})
	proposeTestCommand(t, leader, Command{Type: CommandPut, Key: "two", Value: "2"})
	if err := leader.CreateSnapshotFromStateMachine(2); err != nil {
		t.Fatalf("create leader snapshot: %v", err)
	}
	if leader.lastIncludedIndex != 2 || len(leader.LogEntries()) != 0 {
		t.Fatalf("leader did not compact through index 2: boundary=%d log=%+v", leader.lastIncludedIndex, leader.LogEntries())
	}

	third := proposeTestCommand(t, leader, Command{Type: CommandPut, Key: "three", Value: "3"})
	if third.Index != 3 {
		t.Fatalf("tail entry index = %d, want 3", third.Index)
	}
	cluster.SetOnline("node3", true)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	leader.replicateToPeer(ctx, "node3")
	// Propagate the commit index after the follower stores the tail entry.
	leader.replicateToPeer(ctx, "node3")

	node3 := cluster.Node("node3")
	waitForApplied(t, node3, 3)
	node3.mu.RLock()
	boundaryIndex, boundaryTerm := node3.lastIncludedIndex, node3.lastIncludedTerm
	node3.mu.RUnlock()
	if boundaryIndex != 2 || boundaryTerm != 1 {
		t.Fatalf("follower snapshot boundary = %d/%d, want 2/1", boundaryIndex, boundaryTerm)
	}
	entries := node3.LogEntries()
	if len(entries) != 1 || entries[0].Index != 3 {
		t.Fatalf("follower tail log = %+v, want only index 3", entries)
	}
	for key, want := range map[string]string{"one": "1", "two": "2", "three": "3"} {
		got, ok := cluster.Machine("node3").Get(key)
		if !ok || got != want {
			t.Fatalf("node3 %s = %q, %t; want %q", key, got, ok, want)
		}
	}
}

func TestClusterElectsNewLeaderAfterFailure(
	t *testing.T,
) {
	cluster := newTestCluster(t,
		"node1",
		"node2",
		"node3",
	)

	firstLeader := electTestLeader(
		t,
		cluster,
		"node1",
	)

	proposeTestCommand(
		t,
		firstLeader,
		Command{
			Type:  CommandPut,
			Key:   "before",
			Value: "leader-one",
		},
	)

	cluster.SetOnline("node1", false)

	secondLeader := electTestLeader(
		t,
		cluster,
		"node2",
	)

	if secondLeader.CurrentTerm() != 2 {
		t.Fatalf(
			"expected new leader term 2, got %d",
			secondLeader.CurrentTerm(),
		)
	}

	proposeTestCommand(
		t,
		secondLeader,
		Command{
			Type:  CommandPut,
			Key:   "after",
			Value: "leader-two",
		},
	)

	if firstLeader.State() != StateLeader {
		t.Fatalf(
			"isolated old leader should still believe it is leader, got %s",
			firstLeader.State(),
		)
	}

	cluster.SetOnline("node1", true)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	secondLeader.replicateToPeer(
		ctx,
		"node1",
	)

	// Send commit information after node1 stores the entry.
	secondLeader.replicateToPeer(
		ctx,
		"node1",
	)
	waitForApplied(t, firstLeader, 2)

	if firstLeader.State() != StateFollower {
		t.Fatalf(
			"expected recovered node1 to step down, got %s",
			firstLeader.State(),
		)
	}

	if firstLeader.CurrentTerm() != 2 {
		t.Fatalf(
			"expected recovered node1 term 2, got %d",
			firstLeader.CurrentTerm(),
		)
	}

	if firstLeader.LeaderID() != "node2" {
		t.Fatalf(
			"expected recovered node1 leader ID node2, got %q",
			firstLeader.LeaderID(),
		)
	}

	for _, nodeID := range []string{
		"node1",
		"node2",
		"node3",
	} {
		node := cluster.Node(nodeID)

		if len(node.LogEntries()) != 2 {
			t.Fatalf(
				"%s: expected 2 log entries, got %d",
				nodeID,
				len(node.LogEntries()),
			)
		}

		before, beforeExists :=
			cluster.Machine(nodeID).Get("before")

		after, afterExists :=
			cluster.Machine(nodeID).Get("after")

		if !beforeExists || before != "leader-one" {
			t.Fatalf(
				"%s: incorrect pre-failover value",
				nodeID,
			)
		}

		if !afterExists || after != "leader-two" {
			t.Fatalf(
				"%s: incorrect post-failover value",
				nodeID,
			)
		}
	}
}

func TestIsolatedLeaderCannotCommitWrite(
	t *testing.T,
) {
	cluster := newTestCluster(t,
		"node1",
		"node2",
		"node3",
	)

	leader := electTestLeader(
		t,
		cluster,
		"node1",
	)

	cluster.SetOnline("node1", false)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		100*time.Millisecond,
	)
	defer cancel()

	entry, err := leader.Propose(
		ctx,
		Command{
			Type:  CommandPut,
			Key:   "isolated",
			Value: "value",
		},
	)

	if err == nil {
		t.Fatal(
			"expected isolated leader proposal to fail",
		)
	}

	if !errors.Is(
		err,
		context.DeadlineExceeded,
	) {
		t.Fatalf(
			"expected deadline exceeded, got %v",
			err,
		)
	}

	if entry.Index != 1 {
		t.Fatalf(
			"expected uncommitted entry index 1, got %d",
			entry.Index,
		)
	}

	if leader.CommitIndex() != 0 {
		t.Fatalf(
			"expected commit index 0, got %d",
			leader.CommitIndex(),
		)
	}

	if leader.LastApplied() != 0 {
		t.Fatalf(
			"expected lastApplied 0, got %d",
			leader.LastApplied(),
		)
	}

	if _, exists := cluster.Machine("node1").
		Get("isolated"); exists {

		t.Fatal(
			"uncommitted isolated write reached state machine",
		)
	}
}
