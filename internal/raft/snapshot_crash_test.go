package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

var errCrash = errors.New("crash: write not performed")

// crashBudget lets a fixed number of writes through and fails every later
// one, which stops the code at that write the way a crash would.
type crashBudget struct{ left int } // negative: unlimited

func (b *crashBudget) write() error {
	if b.left == 0 {
		return errCrash
	}
	if b.left > 0 {
		b.left--
	}
	return nil
}

// crashingStorage counts every Raft storage write against the budget.
type crashingStorage struct {
	*FileStorage
	budget *crashBudget
}

func (s crashingStorage) do(write func() error) error {
	if err := s.budget.write(); err != nil {
		return err
	}
	return write()
}

func (s crashingStorage) SaveState(term uint64, votedFor string) error {
	return s.do(func() error { return s.FileStorage.SaveState(term, votedFor) })
}
func (s crashingStorage) SaveLog(entries []LogEntry) error {
	return s.do(func() error { return s.FileStorage.SaveLog(entries) })
}
func (s crashingStorage) AppendLog(entries []LogEntry) error {
	return s.do(func() error { return s.FileStorage.AppendLog(entries) })
}
func (s crashingStorage) SaveMembership(membership Membership) error {
	return s.do(func() error { return s.FileStorage.SaveMembership(membership) })
}
func (s crashingStorage) SaveAppliedIndex(index uint64) error {
	return s.do(func() error { return s.FileStorage.SaveAppliedIndex(index) })
}
func (s crashingStorage) SaveSnapshotBoundary(index, term uint64) error {
	return s.do(func() error { return s.FileStorage.SaveSnapshotBoundary(index, term) })
}

// crashingStore counts the snapshot file write against the same budget.
type crashingStore struct {
	snapshot.Store
	budget *crashBudget
}

func (s crashingStore) Save(saved snapshot.Snapshot) error {
	if err := s.budget.write(); err != nil {
		return err
	}
	return s.Store.Save(saved)
}

var crashPeers = []Peer{{ID: "node1", Address: "127.0.0.1:9001"}, {ID: "node3", Address: "127.0.0.1:9003"}}

// Stop the real createSnapshot and HandleInstallSnapshot at each of their
// writes, then restart from the files left behind the way cmd/server does.
// Before the snapshot file exists nothing may change; after it, the node must
// recover to the snapshot boundary (#24).
func TestRealSnapshotWritesRecoverAfterACrashAtEachWrite(t *testing.T) {
	for _, test := range []struct {
		name        string
		applied     uint64
		snapshot    func(*Node) error
		snapTerm    uint64
		wantSuffix  []uint64
		wantApplied uint64
		wantMembers string // after the snapshot is saved
	}{
		{"create", 4, func(n *Node) error { return n.CreateSnapshot(3, []byte("state")) }, 1, []uint64{4, 5}, 4, allMembers},
		{"install, same history", 2, installAt(3, 1, nil, nil), 1, []uint64{4, 5}, 3, allMembers},
		{"install, other history", 2, installAt(3, 2, nil, nil), 2, nil, 3, allMembers},
		// The leader's snapshot no longer has node3, so installing it also
		// rewrites the membership file.
		{"install, node3 removed", 2, installAt(3, 1, mustJSON(t, VoterConfiguration{OldVoters: []string{"node1", "node2"}, Index: 2}), []byte(`["node1"]`)),
			1, []uint64{4, 5}, 3, "peers=[node1] voters=[node1 node2]"},
	} {
		for crashAt := 0; ; crashAt++ {
			if crashAt > 20 {
				t.Fatal("the snapshot never finished")
			}
			raftDir, snapDir := t.TempDir(), t.TempDir()
			err := runUntilCrash(t, raftDir, snapDir, test.applied, crashAt, test.snapshot)
			if err != nil && !errors.Is(err, errCrash) {
				t.Fatalf("%s, crash at write %d: %v", test.name, crashAt, err)
			}
			node, saved := restart(t, raftDir, snapDir)
			got := describeRecovered(node)
			want := fmt.Sprintf("boundary=0/0 log=[1 2 3 4 5] applied=%d %s", test.applied, allMembers)
			if saved {
				want = fmt.Sprintf("boundary=3/%d log=%v applied=%d %s", test.snapTerm, test.wantSuffix, test.wantApplied, test.wantMembers)
			}
			if got != want {
				t.Fatalf("%s, crash at write %d: got %s, want %s", test.name, crashAt, got, want)
			}
			if err == nil {
				break // the whole operation ran; every earlier write was a crash point
			}
		}
	}
}

const allMembers = "peers=[node1 node3] voters=[node1 node2 node3]"

// installAt installs a leader's snapshot; nil voters and peers leave the
// membership as it is.
func installAt(index, term uint64, voters, peers []byte) func(*Node) error {
	return func(n *Node) error {
		_, err := n.HandleInstallSnapshot(context.Background(), InstallSnapshotRequest{
			Term: 2, LeaderID: "node1", LastIncludedIndex: index, LastIncludedTerm: term, Data: []byte("state"),
			VoterConfiguration: voters, Peers: peers,
		})
		return err
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	mustDo(t, err)
	return data
}

// runUntilCrash builds a node whose log holds entries 1..5 in term 1, then
// runs operation with only crashAt writes allowed.
func runUntilCrash(t *testing.T, raftDir, snapDir string, applied uint64, crashAt int, operation func(*Node) error) error {
	t.Helper()
	files, err := NewFileStorage(raftDir)
	mustDo(t, err)
	t.Cleanup(func() { _ = files.Close() })
	var local []LogEntry
	for i := uint64(1); i <= 5; i++ {
		local = append(local, LogEntry{Index: i, Term: 1, Command: Command{Type: CommandPut, Key: "k", Value: fmt.Sprint(i)}})
	}
	mustDo(t, files.SaveLog(local))
	mustDo(t, files.SaveAppliedIndex(applied))
	store, err := snapshot.NewFileStore(snapDir)
	mustDo(t, err)

	budget := &crashBudget{left: -1}
	node, err := NewNodeWithRaftTransportPeers("node2", crashPeers, crashingStorage{files, budget}, nil, make(chan ApplyMsg, 8), make(chan AppliedMsg, 8))
	mustDo(t, err)
	applies := make(chan SnapshotApplyMsg, 1)
	node.SetSnapshotStore(crashingStore{store, budget})
	node.SetSnapshotApplyChannel(applies)
	go func() { // the state machine restores whatever snapshot reaches it
		select {
		case message := <-applies:
			message.Result <- nil
		case <-t.Context().Done():
		}
	}()
	budget.left = crashAt
	return operation(node)
}

// restart recovers a node from raftDir and snapDir as cmd/server does and
// reports whether a snapshot file was found.
func restart(t *testing.T, raftDir, snapDir string) (*Node, bool) {
	t.Helper()
	store, err := snapshot.NewFileStore(snapDir)
	mustDo(t, err)
	saved, err := store.Load()
	if err != nil && !errors.Is(err, snapshot.ErrNotFound) {
		t.Fatal(err)
	}
	files, err := NewFileStorage(raftDir)
	mustDo(t, err)
	t.Cleanup(func() { _ = files.Close() })
	index := saved.Metadata.LastIncludedIndex
	if index > 0 {
		mustDo(t, files.ReconcileSnapshot(saved.Metadata))
	}
	node, err := NewNodeWithRaftTransportPeers("node2", crashPeers, files, nil, make(chan ApplyMsg, 8), make(chan AppliedMsg, 8))
	mustDo(t, err)
	mustDo(t, node.RestoreSnapshotLearners(saved.LearnerRecords, index))
	mustDo(t, node.RestoreSnapshotVoterConfiguration(saved.VoterConfiguration, index))
	mustDo(t, node.RestoreSnapshotPeers(saved.Peers, index))
	return node, index > 0
}

func describeRecovered(n *Node) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	indexes := []uint64{}
	for _, entry := range n.log {
		indexes = append(indexes, entry.Index)
	}
	peers := slices.Sorted(slices.Values(n.peers))
	return fmt.Sprintf("boundary=%d/%d log=%v applied=%d peers=%v voters=%v", n.lastIncludedIndex, n.lastIncludedTerm, indexes, n.lastApplied, peers, slices.Sorted(slices.Values(n.committedVoterConfiguration.OldVoters)))
}
