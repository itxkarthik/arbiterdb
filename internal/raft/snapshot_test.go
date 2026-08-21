package raft

import (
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
