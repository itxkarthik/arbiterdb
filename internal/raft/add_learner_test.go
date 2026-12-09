package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAddLearnerReplicatesAndIsIdempotent(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	peer := Peer{ID: "node4", Address: "127.0.0.1:8084", Role: MemberLearner}
	if err := leader.AddLearner(ctx, peer); err != nil {
		t.Fatal(err)
	}
	leader.replicateToAll(ctx)
	for _, id := range []string{"node1", "node2", "node3"} {
		node := cluster.Node(id)
		waitForApplied(t, node, 2) // the leader no-op, then the learner
		members := node.PeerDirectory()
		found := false
		for _, member := range members {
			if member == peer {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s did not apply learner: %+v", id, members)
		}
	}
	lastIndex := leader.LastLogIndex()
	if err := leader.AddLearner(ctx, peer); err != nil {
		t.Fatal(err)
	}
	if leader.LastLogIndex() != lastIndex {
		t.Fatal("idempotent request appended another command")
	}
	if err := leader.AddLearner(ctx, Peer{ID: "node4", Address: "127.0.0.1:9999"}); !errors.Is(err, ErrMemberConflict) {
		t.Fatalf("conflict error = %v", err)
	}
	if err := leader.AddLearner(ctx, Peer{ID: "node2", Address: "127.0.0.1:8888"}); !errors.Is(err, ErrMemberConflict) {
		t.Fatalf("voter overwrite error = %v", err)
	}
}

func TestAddLearnerRequiresLeaderAndQuorum(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")
	peer := Peer{ID: "node4", Address: "127.0.0.1:8084", Role: MemberLearner}
	if err := cluster.Node("node2").AddLearner(t.Context(), peer); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower add = %v", err)
	}
	cluster.SetOnline("node2", false)
	cluster.SetOnline("node3", false)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := leader.AddLearner(ctx, peer); err == nil {
		t.Fatal("add succeeded without quorum")
	}
	for _, member := range leader.PeerDirectory() {
		if member.ID == "node4" {
			t.Fatal("uncommitted learner published")
		}
	}
}

func TestAddLearnerRespectsDeadlineWhileAnotherChangeIsInProgress(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	node.membershipGate <- struct{}{}
	defer func() { <-node.membershipGate }()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := node.AddLearner(ctx, Peer{ID: "node4", Address: "127.0.0.1:8084"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting registration error = %v", err)
	}
}

func TestLearnerRegistrationSurvivesRestart(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewNodeWithRaftTransportMembership("node1", MemberVoter, nil, storage, nil, make(chan ApplyMsg, 4), make(chan AppliedMsg, 4))
	if err != nil {
		t.Fatal(err)
	}
	startTestApplication(t, node, newTestKVStateMachine())
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := node.AddLearner(ctx, Peer{ID: "node4", Address: "127.0.0.1:8084"}); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewNodeWithRaftTransportMembership("node1", MemberVoter, nil, storage, nil, make(chan ApplyMsg, 4), make(chan AppliedMsg, 4))
	if err != nil {
		t.Fatal(err)
	}
	members := restarted.Membership()
	if len(members.Peers) != 1 || members.Peers[0].Role != MemberLearner || len(members.LearnerRecords) != 1 {
		t.Fatalf("recovered membership = %+v", members)
	}
}
