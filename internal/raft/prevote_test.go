package raft

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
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

// heartbeatDuringPreVote grants every pre-vote, but first delivers a heartbeat
// from the current leader to the candidate, as if one arrived mid-round.
type heartbeatDuringPreVote struct{ candidate *Node }

func (h heartbeatDuringPreVote) RequestVote(_ context.Context, _ string, req RequestVoteRequest) (RequestVoteResponse, error) {
	if req.PreVote {
		h.candidate.HandleAppendEntries(AppendEntriesRequest{Term: req.Term - 1, LeaderID: "node1"})
	}
	return RequestVoteResponse{Term: req.Term - 1, VoteGranted: true}, nil
}

// A heartbeat that arrives while the pre-vote round is running means the
// leader is alive, so a won pre-vote must not start a real election (#22).
func TestHeartbeatDuringPreVoteCancelsElection(t *testing.T) {
	node := newTestNode(t, "node2", []string{"node1", "node3"})
	node.mu.Lock()
	node.currentTerm = 1
	node.voteTransport = heartbeatDuringPreVote{candidate: node}
	node.mu.Unlock()

	node.runElection(t.Context())
	if node.CurrentTerm() != 1 || node.State() != StateFollower {
		t.Fatalf("term=%d state=%s after a heartbeat during pre-vote, want term 1 follower", node.CurrentTerm(), node.State())
	}
}

// slowSnapshotTransport answers node2's heartbeats, fails node3 and holds
// every snapshot transfer until release is closed.
type slowSnapshotTransport struct {
	release chan struct{}
}

func (slowSnapshotTransport) RequestVote(context.Context, string, RequestVoteRequest) (RequestVoteResponse, error) {
	return RequestVoteResponse{}, errors.New("unused")
}

func (slowSnapshotTransport) AppendEntries(_ context.Context, peer string, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	if peer == "node2" {
		return AppendEntriesResponse{Term: req.Term, Success: true}, nil
	}
	return AppendEntriesResponse{}, errors.New("node3 is down")
}

func (s slowSnapshotTransport) InstallSnapshot(ctx context.Context, _ string, req InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	select {
	case <-s.release:
	case <-ctx.Done():
		return InstallSnapshotResponse{}, ctx.Err()
	}
	return InstallSnapshotResponse{Term: req.Term}, nil
}

// A long snapshot transfer to the only reachable follower must not make the
// leader step down for lack of a quorum (#22).
func TestSnapshotTransferKeepsQuorumContact(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(snapshot.Snapshot{Metadata: snapshot.Metadata{LastIncludedIndex: 5, LastIncludedTerm: 1}, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	transport := slowSnapshotTransport{release: make(chan struct{})}
	node.SetSnapshotStore(store)
	node.appendEntriesTransport = transport
	node.mu.Lock()
	node.currentTerm = 1
	node.state = StateLeader
	node.leaderSince = time.Now().Add(-time.Hour)
	node.lastIncludedIndex, node.lastIncludedTerm = 5, 1
	node.nextIndex["node2"] = 1
	node.mu.Unlock()

	done := make(chan struct{})
	go func() {
		node.replicateRound(t.Context(), "node2")
		close(done)
	}()
	time.Sleep(checkQuorumWindow + 200*time.Millisecond)
	node.checkQuorum()
	state := node.State()
	close(transport.release)
	<-done
	if state != StateLeader {
		t.Fatalf("leader state = %s during a long snapshot transfer to a reachable follower, want leader", state)
	}
}
