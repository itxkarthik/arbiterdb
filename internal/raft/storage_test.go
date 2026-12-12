package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

type failingStorage struct {
	saveStateErr error
	saveLogErr   error
}

func (s failingStorage) SaveState(uint64, string) error { return s.saveStateErr }

func (s failingStorage) SaveLog([]LogEntry) error { return s.saveLogErr }

func (s failingStorage) LoadState() (uint64, string, error) { return 0, "", nil }

func (s failingStorage) LoadLog() ([]LogEntry, error) { return nil, nil }

func TestIDAwareNodePersistsPeerDirectory(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	peers := []Peer{
		{ID: "node2", Address: "127.0.0.1:9002", Role: MemberVoter},
		{ID: "node3", Address: "127.0.0.1:9003", Role: MemberVoter},
	}
	node, err := NewNodeWithRaftTransportPeers("node1", peers, storage, nil, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
	if err != nil {
		t.Fatal(err)
	}
	if got := node.PeerDirectory(); !reflect.DeepEqual(got, peers) {
		t.Fatalf("peer directory = %+v, want %+v", got, peers)
	}

	// The persisted directory is the recovery source. A later process may use a
	// changed bootstrap address, but it must not silently overwrite membership.
	restarted, err := NewNodeWithRaftTransportPeers("node1", []Peer{{ID: "node2", Address: "changed:1"}}, storage, nil, make(chan ApplyMsg, 1), make(chan AppliedMsg, 1))
	if err != nil {
		t.Fatal(err)
	}
	if got := restarted.PeerDirectory(); !reflect.DeepEqual(got, peers) {
		t.Fatalf("recovered peer directory = %+v, want %+v", got, peers)
	}
}

func TestFileStorageReconcilesSnapshotAfterPartialCompaction(t *testing.T) {
	for _, test := range []struct {
		name    string
		entries []LogEntry
	}{
		{
			name: "snapshot saved before log rewrite",
			entries: []LogEntry{
				{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
				{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "b", Value: "2"}},
				{Index: 3, Term: 2, Command: Command{Type: CommandPut, Key: "c", Value: "3"}},
			},
		},
		{
			name: "log rewritten before boundary",
			entries: []LogEntry{
				{Index: 3, Term: 2, Command: Command{Type: CommandPut, Key: "c", Value: "3"}},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			storage, err := NewFileStorage(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := storage.SaveLog(test.entries); err != nil {
				t.Fatal(err)
			}
			if err := storage.SaveAppliedIndex(3); err != nil {
				t.Fatal(err)
			}
			metadata := snapshot.Metadata{LastIncludedIndex: 2, LastIncludedTerm: 1}
			if err := storage.ReconcileSnapshot(metadata); err != nil {
				t.Fatal(err)
			}
			boundary, term, err := storage.LoadSnapshotBoundary()
			if err != nil {
				t.Fatal(err)
			}
			if boundary != 2 || term != 1 {
				t.Fatalf("recovered snapshot boundary = %d/%d", boundary, term)
			}
			entries, err := storage.LoadLog()
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Index != 3 {
				t.Fatalf("recovered suffix = %+v", entries)
			}
			applied, err := storage.LoadAppliedIndex()
			if err != nil || applied != 3 {
				t.Fatalf("recovered applied index = %d, error=%v", applied, err)
			}
		})
	}
}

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

func TestFileStorageMigratesLegacyLogAndAppendsWithoutRewrite(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	first := LogEntry{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "one", Value: "1"}}
	legacy, err := json.Marshal([]LogEntry{first})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(storage.logPath, legacy, 0o644); err != nil {
		t.Fatal(err)
	}

	loaded, err := storage.LoadLog()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 1 || loaded[0] != first {
		t.Fatalf("legacy log = %+v", loaded)
	}
	migrated, err := os.ReadFile(storage.logPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.HasPrefix(bytes.TrimSpace(migrated), []byte("[")) {
		t.Fatal("legacy JSON-array log was not migrated")
	}

	second := LogEntry{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "two", Value: "2"}}
	beforeAppend := append([]byte(nil), migrated...)
	if err := storage.AppendLog([]LogEntry{second}); err != nil {
		t.Fatal(err)
	}
	afterAppend, err := os.ReadFile(storage.logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(afterAppend, beforeAppend) {
		t.Fatal("append rewrote the existing log prefix")
	}
	loaded, err = storage.LoadLog()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 2 || loaded[0] != first || loaded[1] != second {
		t.Fatalf("appended log = %+v", loaded)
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
	startTestApplication(t, node, &recordingStateMachine{})
	// Entry 1 has Raft-side effects (a learner registration), so its application
	// is persisted. Entry 2 is a plain write: the state machine tracks it, and
	// Raft replays it after a restart instead of fsyncing per write (#15).
	if _, err := node.appendEntry(Command{Type: CommandAddLearner, Key: "node4", Value: "127.0.0.1:8084"}); err != nil {
		t.Fatal(err)
	}
	if _, err := node.appendEntry(Command{Type: CommandPut, Key: "key", Value: "value"}); err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	node.commitIndex = 2
	node.notifyProgressLocked()
	node.mu.Unlock()
	waitForApplied(t, node, 2)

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

// AppendLog keeps the log file open (#15); SaveLog atomically replaces the
// file, so later appends must land in the new file, not the replaced one.
func TestFileStorageAppendAfterRewriteLandsInTheLiveFile(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()
	entry := func(index uint64) LogEntry {
		return LogEntry{Index: index, Term: 1, Command: Command{Type: CommandNoop}}
	}
	if err := storage.AppendLog([]LogEntry{entry(1), entry(2)}); err != nil {
		t.Fatal(err)
	}
	if err := storage.SaveLog([]LogEntry{entry(2)}); err != nil {
		t.Fatal(err)
	}
	if err := storage.AppendLog([]LogEntry{entry(3)}); err != nil {
		t.Fatal(err)
	}
	loaded, err := storage.LoadLog()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 2 || loaded[0].Index != 2 || loaded[1].Index != 3 {
		t.Fatalf("log after rewrite and append = %+v, want indexes [2 3]", loaded)
	}
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestLoadMembershipRefusesAnEmptyObject(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	mustDo(t, err)
	t.Cleanup(func() { _ = storage.Close() })
	mustDo(t, os.WriteFile(storage.membershipPath, []byte(`{}`), 0o644))
	if _, err := storage.LoadMembership(); err == nil || !strings.Contains(err.Error(), "no self_role or peers") {
		t.Fatalf("LoadMembership({}) = %v, want the no-members error", err)
	}

	// The legacy peer list of a single-node cluster was saved as null.
	mustDo(t, os.WriteFile(storage.membershipPath, []byte("null"), 0o644))
	membership, err := storage.LoadMembership()
	if err != nil || membership.SelfRole != MemberVoter || len(membership.Peers) != 0 {
		t.Fatalf("LoadMembership(null) = %+v, %v, want a lone voter", membership, err)
	}
}
