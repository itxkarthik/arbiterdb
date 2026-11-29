package raft

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// A failed apply must stop the whole node rather than leave a leader that
// heartbeats but can never apply (issue #4).
func TestRunReturnsApplyFailureAndStopsLoops(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	node.mu.Lock()
	node.log = []LogEntry{{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}}}
	node.commitIndex = 1
	node.mu.Unlock()

	applyFailure := errors.New("disk full")
	go func() {
		msg := <-node.applyCh
		node.appliedCh <- AppliedMsg{Index: msg.Index, Term: msg.Term, Err: applyFailure}
	}()

	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(context.Background()) }()

	select {
	case err := <-runErr:
		if !errors.Is(err, applyFailure) {
			t.Fatalf("Run() = %v, want error wrapping %v", err, applyFailure)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after an apply failure")
	}
	select {
	case <-node.done:
	default:
		t.Fatal("done channel not closed after Run returned")
	}
}

func TestRunReturnsNilOnCancellation(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2", "node3"})
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()
	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run() after cancel = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

// An install waiting on a state-machine worker that has exited must not
// block shutdown forever (issue #5).
func TestHandleInstallSnapshotReturnsWhenNodeStops(t *testing.T) {
	node := newTestNode(t, "node2", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node.SetSnapshotStore(store)
	node.SetSnapshotApplyChannel(make(chan SnapshotApplyMsg)) // no worker ever receives

	handlerErr := make(chan error, 1)
	go func() {
		_, err := node.HandleInstallSnapshot(context.Background(), InstallSnapshotRequest{
			Term: 1, LeaderID: "node1", LastIncludedIndex: 3, LastIncludedTerm: 1, Data: []byte("state"),
		})
		handlerErr <- err
	}()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		_ = node.Run(ctx)
		close(runDone)
	}()
	cancel()
	<-runDone

	select {
	case err := <-handlerErr:
		if !errors.Is(err, ErrNodeStopped) {
			t.Fatalf("HandleInstallSnapshot() = %v, want ErrNodeStopped", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("HandleInstallSnapshot still blocked after the node stopped")
	}
}

func TestHandleInstallSnapshotHonoursContextBeforeHandOff(t *testing.T) {
	node := newTestNode(t, "node2", nil)
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node.SetSnapshotStore(store)
	node.SetSnapshotApplyChannel(make(chan SnapshotApplyMsg))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = node.HandleInstallSnapshot(ctx, InstallSnapshotRequest{
		Term: 1, LeaderID: "node1", LastIncludedIndex: 3, LastIncludedTerm: 1, Data: []byte("state"),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("HandleInstallSnapshot() = %v, want context.DeadlineExceeded", err)
	}
}
