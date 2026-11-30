package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// exportCountingMachine counts full state exports requested by Raft.
type exportCountingMachine struct {
	noopStateMachine
	exports *atomic.Int32
}

func (m exportCountingMachine) Snapshot() ([]byte, error) {
	m.exports.Add(1)
	return []byte("state"), nil
}
func (exportCountingMachine) RestoreSnapshot([]byte) error { return nil }

// A snapshot that keeps failing must be logged, counted and backed off, not
// retried (with a full state export) after every applied entry (#14).
func TestFailedAutomaticSnapshotBacksOff(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	node.SetSnapshotStore(failingSnapshotStore{err: errors.New("disk full")})
	node.SetSnapshotThreshold(8)
	var exports atomic.Int32
	startTestApplication(t, node, exportCountingMachine{exports: &exports})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const applies = 200
	for range applies {
		if _, err := node.Propose(ctx, Command{Type: CommandNoop}); err != nil {
			t.Fatal(err)
		}
	}

	// Threshold 8 with a retry every 8/4 = 2 entries allows about 100 exports;
	// without backoff every entry from index 8 on triggers one.
	if got := exports.Load(); got == 0 || got > applies/2+1 {
		t.Fatalf("state exports = %d, want between 1 and %d", got, applies/2+1)
	}
	// Every export fails; the attempt for the last entry may still be in
	// flight after the final Propose returns, so allow one uncounted export.
	failures := node.Metrics().SnapshotFailures
	if exported := uint64(exports.Load()); failures == 0 || exported-failures > 1 {
		t.Fatalf("SnapshotFailures = %d, exports = %d", failures, exported)
	}
}

// The worker learns whether the snapshot it exported was saved, so it only
// compacts its WAL after a durable save (#13).
func TestSnapshotRequestReportsPersistence(t *testing.T) {
	for _, test := range []struct {
		name    string
		store   snapshot.Store
		wantErr bool
	}{
		{"saved", nil, false},
		{"save fails", failingSnapshotStore{err: errors.New("disk full")}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			node := newTestNode(t, "node1", nil)
			store := test.store
			if store == nil {
				fileStore, err := snapshot.NewFileStore(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				store = fileStore
			}
			node.SetSnapshotStore(store)
			requests := make(chan SnapshotRequest, 1)
			node.SetSnapshotRequestChannel(requests)
			node.mu.Lock()
			node.log = []LogEntry{{Index: 1, Term: 1, Command: Command{Type: CommandNoop}}}
			node.commitIndex, node.lastApplied = 1, 1
			node.mu.Unlock()

			persisted := make(chan error, 1)
			go func() {
				request := <-requests
				request.Result <- SnapshotResult{Data: []byte("state")}
				persisted <- <-request.Persisted
			}()
			createErr := node.CreateSnapshotFromStateMachine(1)
			select {
			case err := <-persisted:
				if (err != nil) != test.wantErr || (createErr != nil) != test.wantErr {
					t.Fatalf("Persisted = %v, Create = %v, want error %t", err, createErr, test.wantErr)
				}
			case <-time.After(time.Second):
				t.Fatal("worker never learned whether the snapshot was saved")
			}
		})
	}
}
