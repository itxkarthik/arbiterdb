package raft

import (
	"errors"
	"testing"
)

type failingStorage struct {
	saveStateErr error
	saveLogErr   error
}

func (s failingStorage) SaveState(uint64, string) error { return s.saveStateErr }

func (s failingStorage) SaveLog([]LogEntry) error { return s.saveLogErr }

func (s failingStorage) LoadState() (uint64, string, error) { return 0, "", nil }

func (s failingStorage) LoadLog() ([]LogEntry, error) { return nil, nil }

func TestStorageRestoresHardStateAndLog(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	node := newTestNode(t, "node1", nil)
	if err := node.SetStorage(storage); err != nil {
		t.Fatal(err)
	}
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if _, err := node.appendEntry(Command{Type: CommandPut, Key: "key", Value: "value"}); err != nil {
		t.Fatal(err)
	}

	restarted := newTestNode(t, "node1", nil)
	if err := restarted.SetStorage(storage); err != nil {
		t.Fatal(err)
	}

	if restarted.CurrentTerm() != 1 {
		t.Fatalf("expected term 1, got %d", restarted.CurrentTerm())
	}
	if restarted.VotedFor() != "node1" {
		t.Fatalf("expected vote for node1, got %q", restarted.VotedFor())
	}
	entries := restarted.LogEntries()
	if len(entries) != 1 || entries[0].Command.Value != "value" {
		t.Fatalf("unexpected restored log: %#v", entries)
	}
}

func TestStorageRestoresFollowerLogMerge(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	node := newTestNode(t, "node1", nil)
	if err := node.SetStorage(storage); err != nil {
		t.Fatal(err)
	}
	response := node.HandleAppendEntries(AppendEntriesRequest{
		Term:         1,
		LeaderID:     "node2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []LogEntry{{
			Index:   1,
			Term:    1,
			Command: Command{Type: CommandPut, Key: "key", Value: "value"},
		}},
	})
	if !response.Success {
		t.Fatal("expected AppendEntries to succeed")
	}

	restarted := newTestNode(t, "node1", nil)
	if err := restarted.SetStorage(storage); err != nil {
		t.Fatal(err)
	}
	entries := restarted.LogEntries()
	if len(entries) != 1 || entries[0].Term != 1 || entries[0].Command.Value != "value" {
		t.Fatalf("unexpected restored log: %#v", entries)
	}
}

func TestStorageRestoresAppliedIndex(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	node := newTestNode(t, "node1", nil)
	if err := node.SetStorage(storage); err != nil {
		t.Fatal(err)
	}
	if err := node.SetStateMachine(&recordingStateMachine{}); err != nil {
		t.Fatal(err)
	}
	if _, err := node.appendEntry(Command{Type: CommandPut, Key: "key", Value: "value"}); err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	node.commitIndex = 1
	node.mu.Unlock()
	if err := node.applyCommittedEntries(); err != nil {
		t.Fatal(err)
	}

	restarted := newTestNode(t, "node1", nil)
	if err := restarted.SetStorage(storage); err != nil {
		t.Fatal(err)
	}
	if restarted.LastApplied() != 1 || restarted.CommitIndex() != 1 {
		t.Fatalf("expected restored applied and commit indexes of 1, got %d and %d", restarted.LastApplied(), restarted.CommitIndex())
	}
}

func TestFailedLogPersistenceDoesNotAppendEntry(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	if err := node.SetStorage(failingStorage{saveLogErr: errors.New("disk full")}); err != nil {
		t.Fatal(err)
	}

	_, err := node.appendEntry(Command{Type: CommandPut, Key: "key", Value: "value"})
	if err == nil {
		t.Fatal("expected append to fail")
	}
	if node.LastLogIndex() != 0 {
		t.Fatalf("expected empty log after failed persistence, got index %d", node.LastLogIndex())
	}
}

func TestFailedHardStatePersistenceDoesNotStartElection(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	if err := node.SetStorage(failingStorage{saveStateErr: errors.New("disk full")}); err != nil {
		t.Fatal(err)
	}

	_, err := node.startElection()
	if err == nil {
		t.Fatal("expected election to fail")
	}
	if node.CurrentTerm() != 0 || node.VotedFor() != "" || node.State() != StateFollower {
		t.Fatalf("node changed despite failed persistence: term=%d vote=%q state=%s", node.CurrentTerm(), node.VotedFor(), node.State())
	}
}
