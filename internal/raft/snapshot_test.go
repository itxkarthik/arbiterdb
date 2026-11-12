package raft

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

type failingSnapshotStore struct{ err error }

func (s failingSnapshotStore) Save(snapshot.Snapshot) error     { return s.err }
func (s failingSnapshotStore) Load() (snapshot.Snapshot, error) { return snapshot.Snapshot{}, s.err }

func TestCreateSnapshotCompactsAppliedLog(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node.SetSnapshotStore(store)

	node.mu.Lock()
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
		{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "b", Value: "2"}},
		{Index: 3, Term: 2, Command: Command{Type: CommandPut, Key: "c", Value: "3"}},
	}
	node.commitIndex = 3
	node.lastApplied = 3
	node.mu.Unlock()

	if err := node.CreateSnapshot(2, []byte("state-at-2")); err != nil {
		t.Fatal(err)
	}
	if node.lastIncludedIndex != 2 || node.lastIncludedTerm != 1 {
		t.Fatalf("boundary = %d/%d", node.lastIncludedIndex, node.lastIncludedTerm)
	}
	entries := node.LogEntries()
	if len(entries) != 1 || entries[0].Index != 3 {
		t.Fatalf("remaining log = %#v", entries)
	}
	if node.LastLogIndex() != 3 || node.LastLogTerm() != 2 {
		t.Fatalf("last log = %d/%d", node.LastLogIndex(), node.LastLogTerm())
	}
	term, ok := node.termAtIndexLocked(2)
	if !ok || term != 1 {
		t.Fatalf("term at snapshot boundary = %d, %t", term, ok)
	}

	saved, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if saved.Metadata.LastIncludedIndex != 2 || saved.Metadata.LastIncludedTerm != 1 || string(saved.Data) != "state-at-2" {
		t.Fatalf("saved snapshot = %#v", saved)
	}
	var savedConfiguration VoterConfiguration
	if err := json.Unmarshal(saved.VoterConfiguration, &savedConfiguration); err != nil {
		t.Fatal(err)
	}
	if !sameVoterSet(savedConfiguration.OldVoters, []string{"node1"}) || savedConfiguration.Joint {
		t.Fatalf("snapshot voter configuration = %+v", savedConfiguration)
	}
}

func TestRestoreSnapshotVoterConfigurationPersistsAcrossRestart(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	peers := []Peer{
		{ID: "node2", Address: "node2", Role: MemberVoter},
		{ID: "node3", Address: "node3", Role: MemberVoter},
		{ID: "node4", Address: "node4", Role: MemberLearner},
	}
	newNode := func() *Node {
		node, err := NewNodeWithRaftTransportMembership(
			"node1", MemberVoter, peers, storage, snapshotTestTransport{},
			make(chan ApplyMsg, 1), make(chan AppliedMsg, 1),
		)
		if err != nil {
			t.Fatal(err)
		}
		return node
	}

	node := newNode()
	configuration := VoterConfiguration{
		OldVoters: []string{"node1", "node2", "node3", "node4"},
		Index:     2,
	}
	data, err := json.Marshal(configuration)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.RestoreSnapshotVoterConfiguration(data, 4); err != nil {
		t.Fatal(err)
	}
	if member := node.Membership().Peers[2]; member.ID != "node4" || member.Role != MemberVoter {
		t.Fatalf("restored peer membership = %+v", member)
	}

	restarted := newNode()
	membership := restarted.Membership()
	if !sameVoterSet(membership.Configuration.OldVoters, configuration.OldVoters) || membership.Configuration.Index != 2 {
		t.Fatalf("restarted voter configuration = %+v", membership.Configuration)
	}
	if membership.Peers[2].Role != MemberVoter {
		t.Fatalf("restarted promoted peer role = %s", membership.Peers[2].Role)
	}
	olderConfiguration, err := json.Marshal(VoterConfiguration{OldVoters: []string{"node1", "node2", "node3"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.RestoreSnapshotVoterConfiguration(olderConfiguration, 1); err != nil {
		t.Fatal(err)
	}
	if !sameVoterSet(restarted.Membership().Configuration.OldVoters, configuration.OldVoters) {
		t.Fatalf("older snapshot downgraded persisted voter configuration: %+v", restarted.Membership().Configuration)
	}
}

func TestCreateSnapshotRejectsUnappliedIndex(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node.SetSnapshotStore(store)
	node.mu.Lock()
	node.log = []LogEntry{{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}}}
	node.mu.Unlock()
	if err := node.CreateSnapshot(1, []byte("state")); !errors.Is(err, ErrSnapshotBeyondApplied) {
		t.Fatalf("error = %v", err)
	}
	if len(node.LogEntries()) != 1 {
		t.Fatal("unapplied log was compacted")
	}
}

func TestSnapshotSaveFailureDoesNotCompactLog(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	node.SetSnapshotStore(failingSnapshotStore{err: errors.New("disk full")})
	node.mu.Lock()
	node.log = []LogEntry{{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}}}
	node.commitIndex, node.lastApplied = 1, 1
	node.mu.Unlock()
	if err := node.CreateSnapshot(1, []byte("state")); err == nil {
		t.Fatal("expected snapshot failure")
	}
	if node.lastIncludedIndex != 0 || len(node.LogEntries()) != 1 {
		t.Fatal("snapshot failure compacted log")
	}
}
