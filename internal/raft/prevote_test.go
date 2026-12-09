package raft

import (
	"sync"
	"testing"
	"time"
)

// fakeClock is a settable clock for PreVote and CheckQuorum tests.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// A follower cut off by a partition keeps timing out. Without PreVote each
// timeout raised its term, and on reconnecting that term forced the healthy
// leader to step down (#22).
func TestPartitionedFollowerDoesNotDisruptLeaderOnReturn(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")
	proposeTestCommand(t, leader, Command{Type: CommandPut, Key: "k", Value: "v"})
	term := leader.CurrentTerm()
	isolated := cluster.Node("node3")

	cluster.SetOnline("node3", false)
	for range 5 {
		isolated.mu.Lock()
		isolated.lastLeaderContact = time.Time{} // its election timeout passed
		isolated.mu.Unlock()
		isolated.runElection(t.Context())
	}
	if got := isolated.CurrentTerm(); got != term {
		t.Fatalf("isolated follower raised its term to %d (leader term %d)", got, term)
	}

	// Back online: the others still hear the leader, so they refuse.
	cluster.SetOnline("node3", true)
	leader.replicateToAll(t.Context())
	isolated.mu.Lock()
	isolated.lastLeaderContact = time.Time{}
	isolated.mu.Unlock()
	isolated.runElection(t.Context())
	if leader.State() != StateLeader || leader.CurrentTerm() != term {
		t.Fatalf("leader state=%s term=%d, want leader in term %d", leader.State(), leader.CurrentTerm(), term)
	}
}

func TestPreVoteNeverChangesTermOrVote(t *testing.T) {
	node := newTestNode(t, "node2", []string{"node1", "node3"})
	response := node.HandleRequestVote(RequestVoteRequest{Term: 5, CandidateID: "node1", PreVote: true})
	if !response.VoteGranted {
		t.Fatal("pre-vote for an up-to-date candidate was refused")
	}
	if node.CurrentTerm() != 0 || node.VotedFor() != "" {
		t.Fatalf("pre-vote changed term=%d votedFor=%q", node.CurrentTerm(), node.VotedFor())
	}
}

// A leader that loses contact with the majority steps down within one election
// timeout instead of accepting proposals that can never commit (#22).
func TestCheckQuorumStepsDownWithoutMajority(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	clock := &fakeClock{now: time.Unix(1000, 0)}
	leaderNode := cluster.Node("node1")
	leaderNode.mu.Lock()
	leaderNode.now = clock.Now
	leaderNode.mu.Unlock()
	leader := electTestLeader(t, cluster, "node1")

	leader.replicateToAll(t.Context())
	clock.Advance(checkQuorumWindow)
	leader.checkQuorum()
	if leader.State() != StateLeader {
		t.Fatal("leader stepped down while every voter answered within the window")
	}

	// One follower down: the leader and node2 are still a majority.
	cluster.SetOnline("node3", false)
	leader.replicateToAll(t.Context())
	clock.Advance(checkQuorumWindow)
	leader.checkQuorum()
	if leader.State() != StateLeader {
		t.Fatal("leader stepped down while it still reached a majority")
	}

	cluster.SetOnline("node2", false)
	leader.replicateToAll(t.Context())
	clock.Advance(checkQuorumWindow + time.Millisecond)
	leader.checkQuorum()
	if leader.State() != StateFollower {
		t.Fatalf("leader state = %s after losing the majority, want follower", leader.State())
	}
	if leader.Metrics().CheckQuorumStepDowns != 1 {
		t.Fatalf("CheckQuorumStepDowns = %d, want 1", leader.Metrics().CheckQuorumStepDowns)
	}
}
