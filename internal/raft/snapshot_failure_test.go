package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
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
