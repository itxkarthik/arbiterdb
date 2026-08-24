package raft

import (
	"context"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

func TestInstallSnapshotRejectsStaleTerm(t *testing.T) {
	node := newTestNode(t, "node2", nil)
	node.mu.Lock()
	node.currentTerm = 4
	node.state = StateCandidate
	node.log = []LogEntry{{Index: 1, Term: 4, Command: Command{Type: CommandPut, Key: "old", Value: "value"}}}
	node.mu.Unlock()

	response, err := node.HandleInstallSnapshot(InstallSnapshotRequest{
		Term:              3,
		LeaderID:          "node1",
		LastIncludedIndex: 1,
		LastIncludedTerm:  3,
		Data:              []byte("ignored"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Term != 4 || node.CurrentTerm() != 4 || node.State() != StateCandidate {
		t.Fatalf("stale snapshot changed node: response=%+v term=%d state=%s", response, node.CurrentTerm(), node.State())
	}
	if got := node.LogEntries(); len(got) != 1 || got[0].Command.Key != "old" {
		t.Fatalf("stale snapshot changed log: %+v", got)
	}
}

func TestInstallSnapshotRestoresAndRetainsMatchingSuffix(t *testing.T) {
	node := newTestNode(t, "node2", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	applies := make(chan SnapshotApplyMsg, 1)
	node.SetSnapshotStore(store)
	node.SetSnapshotApplyChannel(applies)
	node.mu.Lock()
	node.currentTerm = 1
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
		{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "b", Value: "2"}},
		{Index: 3, Term: 2, Command: Command{Type: CommandPut, Key: "c", Value: "3"}},
	}
	node.mu.Unlock()

	done := make(chan SnapshotApplyMsg, 1)
	go func() {
		message := <-applies
		done <- message
		message.Result <- nil
	}()

	response, err := node.HandleInstallSnapshot(InstallSnapshotRequest{
		Term:              2,
		LeaderID:          "node1",
		LastIncludedIndex: 2,
		LastIncludedTerm:  1,
		Data:              []byte("state-through-2"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Term != 2 || node.State() != StateFollower || node.LeaderID() != "node1" {
		t.Fatalf("unexpected follower state: response=%+v status=%+v", response, node.Status())
	}
	if node.CommitIndex() != 2 || node.LastApplied() != 2 {
		t.Fatalf("snapshot did not advance progress: commit=%d applied=%d", node.CommitIndex(), node.LastApplied())
	}
	if got := node.LogEntries(); len(got) != 1 || got[0].Index != 3 {
		t.Fatalf("matching suffix not retained: %+v", got)
	}
	message := <-done
	if string(message.Data) != "state-through-2" || message.LastIncludedIndex != 2 {
		t.Fatalf("incorrect state machine restore request: %+v", message)
	}
	saved, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if saved.Metadata.LastIncludedIndex != 2 || string(saved.Data) != "state-through-2" {
		t.Fatalf("incorrect saved snapshot: %+v", saved)
	}
}

func TestInstallSnapshotDiscardsConflictingSuffix(t *testing.T) {
	node := newTestNode(t, "node2", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	applies := make(chan SnapshotApplyMsg, 1)
	node.SetSnapshotStore(store)
	node.SetSnapshotApplyChannel(applies)
	node.mu.Lock()
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
		{Index: 2, Term: 9, Command: Command{Type: CommandPut, Key: "conflict", Value: "2"}},
		{Index: 3, Term: 9, Command: Command{Type: CommandPut, Key: "conflict", Value: "3"}},
	}
	node.mu.Unlock()
	go func() {
		message := <-applies
		message.Result <- nil
	}()

	_, err = node.HandleInstallSnapshot(InstallSnapshotRequest{Term: 1, LeaderID: "node1", LastIncludedIndex: 2, LastIncludedTerm: 1, Data: []byte("state")})
	if err != nil {
		t.Fatal(err)
	}
	if got := node.LogEntries(); len(got) != 0 {
		t.Fatalf("conflicting suffix retained: %+v", got)
	}
}

type snapshotTestTransport struct{}

func (snapshotTestTransport) RequestVote(context.Context, string, RequestVoteRequest) (RequestVoteResponse, error) {
	return RequestVoteResponse{}, nil
}
func (snapshotTestTransport) AppendEntries(context.Context, string, AppendEntriesRequest) (AppendEntriesResponse, error) {
	return AppendEntriesResponse{}, nil
}
func (snapshotTestTransport) InstallSnapshot(context.Context, string, InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	return InstallSnapshotResponse{}, nil
}

func TestInstallSnapshotHigherTermStepsDownAndRestores(t *testing.T) {
	node := newTestNode(t, "node2", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	applies := make(chan SnapshotApplyMsg, 1)
	node.SetSnapshotStore(store)
	node.SetSnapshotApplyChannel(applies)
	node.mu.Lock()
	node.currentTerm = 1
	node.state = StateLeader
	node.mu.Unlock()
	go func() {
		message := <-applies
		message.Result <- nil
	}()

	response, err := node.HandleInstallSnapshot(InstallSnapshotRequest{
		Term:              2,
		LeaderID:          "node1",
		LastIncludedIndex: 4,
		LastIncludedTerm:  2,
		Data:              []byte("state"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Term != 2 || node.CurrentTerm() != 2 || node.State() != StateFollower || node.LeaderID() != "node1" {
		t.Fatalf("higher-term snapshot did not establish follower state: response=%+v status=%+v", response, node.Status())
	}
}

func TestLeaderIgnoresHigherTermSnapshotResponseBySteppingDown(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2"})
	node.mu.Lock()
	node.currentTerm = 3
	node.state = StateLeader
	node.mu.Unlock()

	if stop := node.processInstallSnapshotResponse("node2", 3, 5, InstallSnapshotResponse{Term: 4}); !stop {
		t.Fatal("higher-term snapshot response did not stop replication")
	}
	if node.CurrentTerm() != 4 || node.State() != StateFollower {
		t.Fatalf("leader did not step down: term=%d state=%s", node.CurrentTerm(), node.State())
	}
}

func TestLeaderBuildsInstallSnapshotForCompactedPeer(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2"})
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node.SetSnapshotStore(store)
	node.appendEntriesTransport = snapshotTestTransport{}
	node.mu.Lock()
	node.currentTerm = 3
	node.state = StateLeader
	node.lastIncludedIndex = 5
	node.lastIncludedTerm = 2
	node.nextIndex["node2"] = 3
	node.mu.Unlock()
	if err := store.Save(snapshot.Snapshot{Metadata: snapshot.Metadata{LastIncludedIndex: 5, LastIncludedTerm: 2}, Data: []byte("snapshot")}); err != nil {
		t.Fatal(err)
	}

	request, _, term, ok := node.buildInstallSnapshotRequest("node2")
	if !ok {
		t.Fatal("leader did not select snapshot for peer behind compacted boundary")
	}
	if term != 3 || request.LastIncludedIndex != 5 || string(request.Data) != "snapshot" {
		t.Fatalf("unexpected install request: %+v term=%d", request, term)
	}
	if stop := node.processInstallSnapshotResponse("node2", 3, 5, InstallSnapshotResponse{Term: 3}); stop {
		t.Fatal("valid install snapshot response stopped replication")
	}
	node.mu.RLock()
	defer node.mu.RUnlock()
	if node.nextIndex["node2"] != 6 || node.matchIndex["node2"] != 5 {
		t.Fatalf("snapshot response did not advance follower progress: next=%d match=%d", node.nextIndex["node2"], node.matchIndex["node2"])
	}
}
