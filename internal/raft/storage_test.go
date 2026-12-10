package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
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

// A crash can stop createSnapshot or HandleInstallSnapshot after any of their
// writes: snapshot file, rewritten log, boundary, applied index. Each disk
// state must recover to the snapshot boundary with a log that continues it,
// and a local suffix from another term must not survive (#24).
func TestSnapshotWritesRecoverAfterACrashAtEveryStep(t *testing.T) {
	put := func(index, term uint64) LogEntry {
		return LogEntry{Index: index, Term: term, Command: Command{Type: CommandPut, Key: "k", Value: fmt.Sprint(index)}}
	}
	// The local log has entries 1..5; the snapshot covers index 3.
	for _, test := range []struct {
		name        string
		localTerm3  uint64 // term of the local entry at the snapshot index
		snapTerm    uint64
		applied     uint64 // applied index before the snapshot
		wantSuffix  []uint64
		wantApplied uint64
	}{
		{"own snapshot", 1, 1, 4, []uint64{4, 5}, 4},
		{"installed snapshot, same history", 1, 1, 2, []uint64{4, 5}, 3},
		{"installed snapshot, other history", 1, 2, 2, nil, 3},
	} {
		local := []LogEntry{put(1, 1), put(2, 1), put(3, test.localTerm3), put(4, test.localTerm3), put(5, test.localTerm3)}
		metadata := snapshot.Metadata{LastIncludedIndex: 3, LastIncludedTerm: test.snapTerm}
		var compacted []LogEntry // what the log rewrite keeps: entries 4..5, unless they are another history
		if test.localTerm3 == test.snapTerm {
			compacted = local[3:]
		}
		for crashAfter := 0; crashAfter <= 4; crashAfter++ {
			t.Run(fmt.Sprintf("%s/crash after step %d", test.name, crashAfter), func(t *testing.T) {
				node := crashAndRecover(t, local, compacted, test.applied, metadata, crashAfter)
				node.mu.Lock()
				defer node.mu.Unlock()
				var suffix []uint64
				for _, entry := range node.log {
					suffix = append(suffix, entry.Index)
				}
				if crashAfter == 0 {
					if node.lastIncludedIndex != 0 || len(node.log) != 5 || node.lastApplied != test.applied {
						t.Fatalf("untouched state changed: boundary=%d log=%v applied=%d", node.lastIncludedIndex, suffix, node.lastApplied)
					}
					return
				}
				if node.lastIncludedIndex != 3 || node.lastIncludedTerm != test.snapTerm {
					t.Fatalf("boundary = %d/%d, want 3/%d", node.lastIncludedIndex, node.lastIncludedTerm, test.snapTerm)
				}
				if fmt.Sprint(suffix) != fmt.Sprint(test.wantSuffix) {
					t.Fatalf("log after boundary = %v, want %v", suffix, test.wantSuffix)
				}
				if node.lastApplied != test.wantApplied {
					t.Fatalf("lastApplied = %d, want %d", node.lastApplied, test.wantApplied)
				}
			})
		}
	}
}

// crashAndRecover writes the disk state a snapshot leaves when it stops after
// crashAfter of its four writes, then recovers it the way the server does.
func crashAndRecover(t *testing.T, local, compacted []LogEntry, applied uint64, metadata snapshot.Metadata, crashAfter int) *Node {
	t.Helper()
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = storage.Close() })
	mustDo(t, storage.SaveLog(local))
	mustDo(t, storage.SaveAppliedIndex(applied))
	index, term := metadata.LastIncludedIndex, metadata.LastIncludedTerm
	steps := []func() error{
		func() error { return nil }, // 1: snapshot file written; only its metadata reaches recovery
		func() error { return storage.SaveLog(compacted) },
		func() error { return storage.SaveSnapshotBoundary(index, term) },
		func() error { return storage.SaveAppliedIndex(max(applied, index)) },
	}
	for _, step := range steps[:crashAfter] {
		mustDo(t, step())
	}
	if crashAfter == 0 { // no snapshot file: nothing to reconcile
		metadata = snapshot.Metadata{}
	}
	mustDo(t, storage.ReconcileSnapshot(metadata))
	node := newTestNode(t, "node1", []string{"node2", "node3"})
	mustDo(t, node.SetStorage(storage))
	return node
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
