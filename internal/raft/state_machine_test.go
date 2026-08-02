package raft

import (
	"errors"
	"testing"
)

type recordingStateMachine struct {
	commands []Command
	failAt   int
}

func (s *recordingStateMachine) Apply(
	command Command,
) error {
	s.commands = append(s.commands, command)

	if s.failAt > 0 &&
		len(s.commands) == s.failAt {

		return errors.New("apply failed")
	}

	return nil
}

func TestApplyCommittedEntriesInOrder(t *testing.T) {
	stateMachine := &recordingStateMachine{}
	node := newTestNode(t, "node1", nil)

	if err := node.SetStateMachine(stateMachine); err != nil {
		t.Fatal(err)
	}

	node.mu.Lock()

	node.log = []LogEntry{
		{
			Index: 1,
			Term:  1,
			Command: Command{
				Type:  CommandPut,
				Key:   "a",
				Value: "1",
			},
		},
		{
			Index: 2,
			Term:  1,
			Command: Command{
				Type:  CommandPut,
				Key:   "b",
				Value: "2",
			},
		},
		{
			Index: 3,
			Term:  1,
			Command: Command{
				Type: CommandDelete,
				Key:  "a",
			},
		},
	}

	node.commitIndex = 3
	node.mu.Unlock()

	if err := node.applyCommittedEntries(); err != nil {
		t.Fatal(err)
	}

	if node.LastApplied() != 3 {
		t.Fatalf(
			"expected lastApplied 3, got %d",
			node.LastApplied(),
		)
	}

	if len(stateMachine.commands) != 3 {
		t.Fatalf(
			"expected 3 commands, got %d",
			len(stateMachine.commands),
		)
	}
}

func TestDoesNotApplyUncommittedEntries(t *testing.T) {
	stateMachine := &recordingStateMachine{}
	node := newTestNode(t, "node1", nil)

	if err := node.SetStateMachine(stateMachine); err != nil {
		t.Fatal(err)
	}

	node.mu.Lock()

	node.log = []LogEntry{
		{
			Index: 1,
			Term:  1,
			Command: Command{
				Type:  CommandPut,
				Key:   "x",
				Value: "10",
			},
		},
	}

	node.commitIndex = 0
	node.mu.Unlock()

	if err := node.applyCommittedEntries(); err != nil {
		t.Fatal(err)
	}

	if len(stateMachine.commands) != 0 {
		t.Fatal("uncommitted entry was applied")
	}

	if node.LastApplied() != 0 {
		t.Fatalf(
			"expected lastApplied 0, got %d",
			node.LastApplied(),
		)
	}
}

func TestApplyFailureDoesNotAdvanceLastApplied(
	t *testing.T,
) {
	stateMachine := &recordingStateMachine{
		failAt: 2,
	}

	node := newTestNode(t, "node1", nil)

	if err := node.SetStateMachine(stateMachine); err != nil {
		t.Fatal(err)
	}

	node.mu.Lock()

	node.log = []LogEntry{
		{
			Index: 1,
			Term:  1,
			Command: Command{
				Type:  CommandPut,
				Key:   "a",
				Value: "1",
			},
		},
		{
			Index: 2,
			Term:  1,
			Command: Command{
				Type:  CommandPut,
				Key:   "b",
				Value: "2",
			},
		},
	}

	node.commitIndex = 2
	node.mu.Unlock()

	err := node.applyCommittedEntries()
	if err == nil {
		t.Fatal("expected apply failure")
	}

	if node.LastApplied() != 1 {
		t.Fatalf(
			"expected lastApplied 1, got %d",
			node.LastApplied(),
		)
	}
}

func TestSingleNodeProposalIsApplied(t *testing.T) {
	stateMachine := &recordingStateMachine{}
	node := newTestNode(t, "node1", nil)

	if err := node.SetStateMachine(stateMachine); err != nil {
		t.Fatal(err)
	}

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	entry, err := node.Propose(
		t.Context(),
		Command{
			Type:  CommandPut,
			Key:   "x",
			Value: "10",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if node.CommitIndex() != entry.Index {
		t.Fatalf(
			"expected commitIndex %d, got %d",
			entry.Index,
			node.CommitIndex(),
		)
	}

	if node.LastApplied() != entry.Index {
		t.Fatalf(
			"expected lastApplied %d, got %d",
			entry.Index,
			node.LastApplied(),
		)
	}
}