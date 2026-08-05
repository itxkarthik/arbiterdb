package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

type recordingStateMachine struct {
	commands []Command
	failAt   int
}

func (s *recordingStateMachine) Apply(command Command) error {
	s.commands = append(s.commands, command)
	if s.failAt > 0 && len(s.commands) == s.failAt {
		return errors.New("apply failed")
	}
	return nil
}

func waitForApplied(t *testing.T, node *Node, index uint64) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if node.LastApplied() == index {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for applied index %d; got %d", index, node.LastApplied())
}

func TestApplyLoopDeliversCommittedEntriesInOrder(t *testing.T) {
	machine := &recordingStateMachine{}
	node := newTestNode(t, "node1", nil)
	node.mu.Lock()
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
		{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "b", Value: "2"}},
		{Index: 3, Term: 1, Command: Command{Type: CommandDelete, Key: "a"}},
	}
	node.commitIndex = 3
	node.notifyProgressLocked()
	node.mu.Unlock()

	startTestApplication(t, node, machine)
	waitForApplied(t, node, 3)
	if len(machine.commands) != 3 {
		t.Fatalf("expected 3 commands, got %d", len(machine.commands))
	}
	for i, entry := range node.LogEntries() {
		if machine.commands[i] != entry.Command {
			t.Fatalf("command %d = %+v, want %+v", i, machine.commands[i], entry.Command)
		}
	}
}

func TestApplyLoopDoesNotDeliverUncommittedEntries(t *testing.T) {
	node := newTestNode(t, "node1", nil)
	node.mu.Lock()
	node.log = []LogEntry{{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "x", Value: "10"}}}
	node.mu.Unlock()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go node.runApplyLoop(ctx)
	select {
	case msg := <-node.applyCh:
		t.Fatalf("unexpected apply message: %+v", msg)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestApplyFailureDoesNotAdvanceLastApplied(t *testing.T) {
	machine := &recordingStateMachine{failAt: 2}
	node := newTestNode(t, "node1", nil)
	node.mu.Lock()
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
		{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "b", Value: "2"}},
	}
	node.commitIndex = 2
	node.notifyProgressLocked()
	node.mu.Unlock()

	startTestApplication(t, node, machine)
	waitForApplied(t, node, 1)
	deadline := time.Now().Add(time.Second)
	for node.LastApplyError() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if node.LastApplied() != 1 {
		t.Fatalf("expected lastApplied 1, got %d", node.LastApplied())
	}
	if node.LastApplyError() == nil {
		t.Fatal("expected apply failure")
	}
}

func TestSingleNodeProposalIsApplied(t *testing.T) {
	machine := &recordingStateMachine{}
	node := newTestNode(t, "node1", nil)
	startTestApplication(t, node, machine)
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	entry, err := node.Propose(t.Context(), Command{Type: CommandPut, Key: "x", Value: "10"})
	if err != nil {
		t.Fatal(err)
	}
	if node.CommitIndex() != entry.Index || node.LastApplied() != entry.Index {
		t.Fatalf("expected committed and applied index %d, got %d and %d", entry.Index, node.CommitIndex(), node.LastApplied())
	}
}
