package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// addTestLearner starts a learner that knows node1..node3 as voters and
// registers it through the leader. The test transport routes by address, so
// the node is also registered under its address.
func addTestLearner(t *testing.T, cluster *testCluster, leader *Node, id string) {
	t.Helper()
	voters := []Peer{{ID: "node1", Address: "node1"}, {ID: "node2", Address: "node2"}, {ID: "node3", Address: "node3"}}
	node, err := NewNodeWithRaftTransportMembership(id, MemberLearner, voters, &memoryStorage{}, cluster, make(chan ApplyMsg, 64), make(chan AppliedMsg, 64))
	if err != nil {
		t.Fatal(err)
	}
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node.SetSnapshotStore(store)
	machine := newTestKVStateMachine()
	startTestApplication(t, node, machine)
	cluster.mu.Lock()
	address := id + ":1"
	cluster.nodes[id], cluster.machines[id], cluster.online[id] = node, machine, true
	cluster.nodes[address], cluster.online[address] = node, true
	cluster.mu.Unlock()
	if err := leader.AddLearner(removalContext(t), Peer{ID: id, Address: address, Role: MemberLearner}); err != nil {
		t.Fatal(err)
	}
	leader.replicateToAll(t.Context()) // no heartbeat loop runs in these tests
}

// assertVoters checks the leader is on the stable set want, no longer lists
// the departed members, and commits without them.
func assertVoters(t *testing.T, cluster *testCluster, leader *Node, want, departed []string) {
	t.Helper()
	if got := leader.Membership().Configuration; got.Joint || !sameVoterSet(got.OldVoters, want) {
		t.Fatalf("voter set = %+v, want stable %v", got, want)
	}
	for _, id := range departed {
		if slices.Contains(leader.Peers(), id) {
			t.Fatalf("leader still replicates to %s: peers %v", id, leader.Peers())
		}
		cluster.SetOnline(id, false)
	}
	proposeTestCommand(t, leader, Command{Type: CommandPut, Key: "after", Value: "change"})
	for _, id := range want {
		waitForApplied(t, cluster.Node(id), leader.LastLogIndex())
	}
}

// Replacing two of three voters takes one joint configuration (#42).
func TestChangeVotersReplacesTwoVotersInOneStep(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")
	addTestLearner(t, cluster, leader, "node4")
	addTestLearner(t, cluster, leader, "node5")

	target := []string{"node5", "node1", "node4"}
	if err := leader.ChangeVoters(removalContext(t), target); err != nil {
		t.Fatal(err)
	}
	begins := 0
	for _, entry := range leader.LogEntries() {
		if entry.Command.Type == CommandBeginJointConfiguration {
			begins++
		}
	}
	if begins != 1 {
		t.Fatalf("log holds %d joint configurations, want 1", begins)
	}
	assertVoters(t, cluster, leader, target, []string{"node2", "node3"})
	// The leader drops them from its peer list, so the entries carrying the
	// removals are the last chance to tell them the Finalize committed.
	waitForCondition(t, time.Second, func() bool {
		return !cluster.nodes["node2"].IsVoter() && !cluster.nodes["node3"].IsVoter()
	})

	if err := leader.ChangeVoters(removalContext(t), target); err != nil {
		t.Fatalf("repeating the change: %v", err)
	}
	for _, tc := range []struct {
		voters []string
		want   error
	}{
		{nil, ErrInvalidMember},
		{[]string{"node1", "node1"}, ErrInvalidMember},
		{[]string{"node1", "node9"}, ErrMemberNotFound},
	} {
		if err := leader.ChangeVoters(removalContext(t), tc.voters); !errors.Is(err, tc.want) {
			t.Fatalf("ChangeVoters(%v) = %v, want %v", tc.voters, err, tc.want)
		}
	}
}

// A leader that crashes after the joint configuration commits leaves the
// change half done; the retry on the new leader finishes it (#42).
func TestChangeVotersResumesAfterLeaderCrashInJointPhase(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	oldLeader := electTestLeader(t, cluster, "node2")
	addTestLearner(t, cluster, oldLeader, "node4")
	addTestLearner(t, cluster, oldLeader, "node5")

	target := []string{"node1", "node4", "node5"}
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"node1", "node2", "node3"},
		NewVoters: target,
		Joint:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	proposeTestCommand(t, oldLeader, joint)
	cluster.SetOnline("node2", false)

	// Not electTestLeader: the new leader finalizes the inherited joint
	// configuration on its own, so its applied index does not stop at the
	// index electTestLeader waits for.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	newLeader := cluster.Node("node1")
	for _, node := range []*Node{newLeader, cluster.Node("node3"), cluster.Node("node4"), cluster.Node("node5")} {
		node.mu.Lock()
		node.lastLeaderContact = time.Time{}
		node.mu.Unlock()
	}
	newLeader.runElection(ctx)
	if newLeader.State() != StateLeader {
		t.Fatalf("node1 did not become leader: state=%s", newLeader.State())
	}
	if err := newLeader.ChangeVoters(ctx, target); err != nil {
		t.Fatal(err)
	}
	assertVoters(t, cluster, newLeader, target, []string{"node2", "node3"})
}

// A replaced leader is removed like any other departed voter: the removals
// commit with the Finalize entry. Success means the change is done; only a
// not-leader error asks for a retry on the new leader (#42).
func TestChangeVotersReplacingTheLeaderRemovesIt(t *testing.T) {
	for _, target := range [][]string{{"node1", "node4", "node5"}, {"node1", "node3", "node4"}} {
		t.Run(fmt.Sprint(target), func(t *testing.T) {
			cluster := newTestCluster(t, "node1", "node2", "node3")
			oldLeader := electTestLeader(t, cluster, "node2")
			addTestLearner(t, cluster, oldLeader, "node4")
			addTestLearner(t, cluster, oldLeader, "node5")

			err := oldLeader.ChangeVoters(removalContext(t), target)
			newLeader := electTestLeader(t, cluster, "node1")
			var notLeader *NotLeaderError
			if errors.As(err, &notLeader) {
				err = newLeader.ChangeVoters(removalContext(t), target)
			}
			if err != nil {
				t.Fatalf("replacing the leader: %v", err)
			}
			var departed []string
			for _, id := range []string{"node2", "node3"} {
				if !slices.Contains(target, id) {
					departed = append(departed, id)
				}
			}
			assertVoters(t, cluster, newLeader, target, departed)
		})
	}
}

// While a joint configuration is in progress, removing a learner it is adding
// is refused: the removal would commit and then be skipped on apply (#42).
func TestRemovingAJointNewVoterIsRefused(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")
	addTestLearner(t, cluster, leader, "node4")
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"node1", "node2", "node3"},
		NewVoters: []string{"node1", "node2", "node3", "node4"},
		Joint:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	leader.mu.Lock()
	_, err = leader.appendEntryLocked(joint)
	leader.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.RemoveMember(removalContext(t), "node4"); !errors.Is(err, ErrConfigurationInProgress) {
		t.Fatalf("removing a joint new voter: error = %v, want ErrConfigurationInProgress", err)
	}
}
