package raft

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
	"slices"
	"testing"
	"time"
)

func removalContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// Removing a follower shrinks the voter set, so commits continue with the
// smaller quorum, and the member is dropped from every peer list (#21).
func TestRemoveFollowerShrinksQuorum(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")

	if err := leader.RemoveMember(removalContext(t), "node3"); err != nil {
		t.Fatal(err)
	}
	if got := leader.Membership().Configuration; got.Joint || !sameVoterSet(got.OldVoters, []string{"node1", "node2"}) {
		t.Fatalf("leader voter set = %+v, want stable [node1 node2]", got)
	}
	if slices.Contains(leader.Peers(), "node3") {
		t.Fatalf("leader still replicates to node3: peers %v", leader.Peers())
	}

	// node3 is gone from the quorum: losing it changes nothing.
	cluster.SetOnline("node3", false)
	proposeTestCommand(t, leader, Command{Type: CommandPut, Key: "after", Value: "removal"})
	leader.replicateToAll(t.Context())
	node2 := cluster.Node("node2")
	waitForApplied(t, node2, leader.LastLogIndex())
	if slices.Contains(node2.Peers(), "node3") {
		t.Fatalf("node2 still lists node3: %v", node2.Peers())
	}

	if err := leader.RemoveMember(removalContext(t), "node3"); !errors.Is(err, ErrMemberNotFound) {
		t.Fatalf("second removal error = %v, want ErrMemberNotFound", err)
	}
	if err := leader.RemoveMember(removalContext(t), "node2"); err != nil {
		t.Fatal(err)
	}
	if err := leader.RemoveMember(removalContext(t), "node1"); !errors.Is(err, ErrInvalidMember) {
		t.Fatalf("removing the last voter: error = %v, want ErrInvalidMember", err)
	}
}

// A leader that removes itself steps down once the new voter set commits; the
// new leader finishes the removal, and the removed node cannot start an
// election (#21).
func TestRemoveLeaderHandsOffAndCannotDisrupt(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	oldLeader := electTestLeader(t, cluster, "node1")

	var notLeader *NotLeaderError
	if err := oldLeader.RemoveMember(removalContext(t), "node1"); !errors.As(err, &notLeader) {
		t.Fatalf("self-removal error = %v, want NotLeaderError", err)
	}
	if oldLeader.State() != StateFollower || oldLeader.IsVoter() {
		t.Fatalf("removed leader state=%s voter=%t, want non-voting follower", oldLeader.State(), oldLeader.IsVoter())
	}

	newLeader := electTestLeader(t, cluster, "node2")
	if err := newLeader.RemoveMember(removalContext(t), "node1"); err != nil {
		t.Fatalf("finishing the removal on the new leader: %v", err)
	}
	if slices.Contains(newLeader.Peers(), "node1") {
		t.Fatalf("new leader still lists node1: %v", newLeader.Peers())
	}
	proposeTestCommand(t, newLeader, Command{Type: CommandPut, Key: "k", Value: "v"})

	term := newLeader.CurrentTerm()
	oldLeader.runElection(t.Context())
	if oldLeader.State() == StateCandidate || newLeader.CurrentTerm() != term || newLeader.State() != StateLeader {
		t.Fatalf("removed node disrupted the cluster: removed=%s leader=%s term %d -> %d", oldLeader.State(), newLeader.State(), term, newLeader.CurrentTerm())
	}
}

// An uncommitted Begin entry that a new leader overwrites must not leave the
// follower on the joint configuration (#21).
func TestTruncatedConfigurationEntryRollsBack(t *testing.T) {
	node := newTestNode(t, "node2", []string{"node1", "node3"})
	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		Joint:     true,
		OldVoters: []string{"node1", "node2", "node3"},
		NewVoters: []string{"node1", "node2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	noop := Command{Type: CommandNoop}
	if resp := node.HandleAppendEntries(AppendEntriesRequest{Term: 1, LeaderID: "node1", LeaderCommit: 1, Entries: []LogEntry{
		{Index: 1, Term: 1, Command: noop},
		{Index: 2, Term: 1, Command: joint},
	}}); !resp.Success {
		t.Fatal("follower rejected the entries")
	}
	node.mu.RLock()
	joined := node.voterConfiguration.Joint
	node.mu.RUnlock()
	if !joined {
		t.Fatal("test setup: the uncommitted Begin entry should be active")
	}

	if resp := node.HandleAppendEntries(AppendEntriesRequest{Term: 2, LeaderID: "node3", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 1, Entries: []LogEntry{
		{Index: 2, Term: 2, Command: noop},
	}}); !resp.Success {
		t.Fatal("follower rejected the new leader's entries")
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if got := node.voterConfiguration; got.Joint || !sameVoterSet(got.OldVoters, []string{"node1", "node2", "node3"}) {
		t.Fatalf("active configuration = %+v, want the original stable voters", got)
	}
}

// A removal whose Finalize timed out on a leader that kept its leadership is
// finished by retrying it, instead of being refused as a transition already
// in progress (#21).
func TestRemoveMemberResumesAfterFinalizeTimeout(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")

	joint, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		Joint: true, OldVoters: []string{"node1", "node2", "node3"}, NewVoters: []string{"node1", "node2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Propose(removalContext(t), joint); err != nil {
		t.Fatal(err)
	}
	// Finalize needs node2 under both quorums; without it the proposal times out.
	cluster.SetOnline("node2", false)
	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := leader.proposeFinalConfiguration(short, []string{"node1", "node2"}); err == nil {
		t.Fatal("test setup: Finalize committed without node2")
	}
	cluster.SetOnline("node2", true)

	if err := leader.RemoveMember(removalContext(t), "node3"); err != nil {
		t.Fatalf("retrying the interrupted removal: %v", err)
	}
	if got := leader.Membership().Configuration; got.Joint || !sameVoterSet(got.OldVoters, []string{"node1", "node2"}) {
		t.Fatalf("voter set = %+v, want stable [node1 node2]", got)
	}
	if slices.Contains(leader.Peers(), "node3") {
		t.Fatalf("leader still lists node3: %v", leader.Peers())
	}
	// A joint configuration for a different member is still refused.
	other, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		Joint: true, OldVoters: []string{"node1", "node2"}, NewVoters: []string{"node1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Propose(removalContext(t), other); err != nil {
		t.Fatal(err)
	}
	if err := leader.RemoveMember(removalContext(t), "node1"); !errors.Is(err, ErrConfigurationInProgress) {
		t.Fatalf("removing a member another transition does not remove: error = %v, want ErrConfigurationInProgress", err)
	}
}

// A node that was offline during a removal and catches up from a snapshot
// taken afterwards must drop the removed member too, and keep it dropped
// after a restart (#21).
func TestSnapshotCarriesMemberRemoval(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	leader := electTestLeader(t, cluster, "node1")
	if err := leader.RemoveMember(removalContext(t), "node3"); err != nil {
		t.Fatal(err)
	}
	leaderStore, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	leader.SetSnapshotStore(leaderStore)
	if err := leader.CreateSnapshot(leader.LastApplied(), []byte("state")); err != nil {
		t.Fatal(err)
	}
	saved, err := leaderStore.Load()
	if err != nil {
		t.Fatal(err)
	}

	// node2 as it was before the removal, with durable membership.
	directory := t.TempDir()
	newNode2 := func() *Node {
		storage, err := NewFileStorage(directory)
		if err != nil {
			t.Fatal(err)
		}
		node, err := NewNodeWithRaftTransportMembership("node2", MemberVoter, []Peer{
			{ID: "node1", Address: "127.0.0.1:9001", Role: MemberVoter},
			{ID: "node3", Address: "127.0.0.1:9003", Role: MemberVoter},
		}, storage, snapshotTestTransport{}, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
		if err != nil {
			t.Fatal(err)
		}
		return node
	}
	follower := newNode2()
	followerStore, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	applies := make(chan SnapshotApplyMsg, 1)
	follower.SetSnapshotStore(followerStore)
	follower.SetSnapshotApplyChannel(applies)
	go func() {
		message := <-applies
		message.Result <- nil
	}()
	if _, err := follower.HandleInstallSnapshot(t.Context(), InstallSnapshotRequest{
		Term: leader.CurrentTerm(), LeaderID: "node1",
		LastIncludedIndex: saved.Metadata.LastIncludedIndex, LastIncludedTerm: saved.Metadata.LastIncludedTerm,
		Data: saved.Data, LearnerRecords: saved.LearnerRecords, VoterConfiguration: saved.VoterConfiguration, Peers: saved.Peers,
	}); err != nil {
		t.Fatal(err)
	}
	if got := follower.Peers(); !slices.Equal(got, []string{"node1"}) {
		t.Fatalf("peers after installing the snapshot = %v, want [node1]", got)
	}
	if got := newNode2().Peers(); !slices.Equal(got, []string{"node1"}) {
		t.Fatalf("peers after restart = %v, want [node1]", got)
	}
}

// On restart, a snapshot older than the saved membership must not undo
// membership changes applied after it; one at least as new still applies (#21).
func TestRestartKeepsMembershipChangesNewerThanSnapshot(t *testing.T) {
	restart := func(t *testing.T, applied, snapshotIndex uint64) *Node {
		t.Helper()
		directory := t.TempDir()
		storage, err := NewFileStorage(directory)
		if err != nil {
			t.Fatal(err)
		}
		var entries []LogEntry
		for index := uint64(1); index <= 3; index++ {
			entries = append(entries, LogEntry{Index: index, Term: 1, Command: Command{Type: CommandNoop}})
		}
		// node4 joined after the snapshot's peer list was taken; node5 was
		// removed after its learner record was.
		if err := storage.SaveLog(entries); err != nil {
			t.Fatal(err)
		}
		if err := storage.SaveAppliedIndex(applied); err != nil {
			t.Fatal(err)
		}
		if err := storage.SaveMembership(Membership{SelfRole: MemberVoter, Peers: []Peer{
			{ID: "node2", Address: "127.0.0.1:9002", Role: MemberVoter},
			{ID: "node4", Address: "127.0.0.1:9004", Role: MemberLearner},
		}, LearnerRecords: []LearnerRecord{{Index: 3, Peer: Peer{ID: "node4", Address: "127.0.0.1:9004", Role: MemberLearner}}}}); err != nil {
			t.Fatal(err)
		}
		node, err := NewNodeWithRaftTransportMembership("node1", MemberVoter, nil, storage, snapshotTestTransport{}, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
		if err != nil {
			t.Fatal(err)
		}
		learners, err := json.Marshal([]LearnerRecord{{Index: 1, Peer: Peer{ID: "node5", Address: "127.0.0.1:9005", Role: MemberLearner}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := node.RestoreSnapshotLearners(learners, snapshotIndex); err != nil {
			t.Fatal(err)
		}
		if err := node.RestoreSnapshotPeers([]byte(`["node2","node5"]`), snapshotIndex); err != nil {
			t.Fatal(err)
		}
		return node
	}

	t.Run("saved membership newer", func(t *testing.T) {
		if got := restart(t, 3, 2).Peers(); !slices.Equal(got, []string{"node2", "node4"}) {
			t.Fatalf("peers = %v, want the saved [node2 node4]", got)
		}
	})
	t.Run("snapshot as new", func(t *testing.T) {
		if got := restart(t, 3, 3).Peers(); !slices.Equal(got, []string{"node2", "node5"}) {
			t.Fatalf("peers = %v, want the snapshot's [node2 node5]", got)
		}
	})
}

// A follower that receives a removal, a re-add of the same ID at a new
// address and its promotion in one batch must apply all of them; judging the
// removal by the not-yet-applied promotion used to skip it and halt the
// follower on the conflicting re-add (#21).
func TestFollowerAppliesRemovalBeforeLaterReaddAndPromotion(t *testing.T) {
	cluster := newTestCluster(t, "node1", "node2", "node3")
	follower := cluster.Node("node2")
	configuration := func(kind CommandType, c VoterConfiguration) Command {
		command, err := configurationCommand(kind, c)
		if err != nil {
			t.Fatal(err)
		}
		return command
	}
	all, kept := []string{"node1", "node2", "node3"}, []string{"node1", "node2"}
	commands := []Command{
		{Type: CommandNoop},
		configuration(CommandBeginJointConfiguration, VoterConfiguration{Joint: true, OldVoters: all, NewVoters: kept}),
		configuration(CommandFinalizeConfiguration, VoterConfiguration{OldVoters: kept}),
		{Type: CommandRemoveMember, Key: "node3"},
		{Type: CommandAddLearner, Key: "node3", Value: "127.0.0.1:19333"},
		configuration(CommandBeginJointConfiguration, VoterConfiguration{Joint: true, OldVoters: kept, NewVoters: all}),
		configuration(CommandFinalizeConfiguration, VoterConfiguration{OldVoters: all}),
	}
	entries := make([]LogEntry, len(commands))
	for i, command := range commands {
		entries[i] = LogEntry{Index: uint64(i + 1), Term: 1, Command: command}
	}
	// The first removal step is applied; the rest arrives in one batch, so the
	// promotion's Begin is in the log before the removal is applied.
	if resp := follower.HandleAppendEntries(AppendEntriesRequest{Term: 1, LeaderID: "node1", LeaderCommit: 3, Entries: entries[:3]}); !resp.Success {
		t.Fatal("follower rejected the removal's configuration entries")
	}
	waitForApplied(t, follower, 3)
	if resp := follower.HandleAppendEntries(AppendEntriesRequest{Term: 1, LeaderID: "node1", PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: uint64(len(entries)), Entries: entries[3:]}); !resp.Success {
		t.Fatal("follower rejected the batch")
	}
	waitForApplied(t, follower, uint64(len(entries)))
	if err := follower.LastApplyError(); err != nil {
		t.Fatalf("apply error: %v", err)
	}
	for _, peer := range follower.PeerDirectory() {
		if peer.ID == "node3" && peer.Address != "127.0.0.1:19333" {
			t.Fatalf("node3 address = %s, want the re-added address", peer.Address)
		}
	}
}
