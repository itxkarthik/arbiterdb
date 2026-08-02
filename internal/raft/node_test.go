package raft

import "testing"

func TestNewNode(t *testing.T) {
	node := newTestNode(t,
		"node1",
		[]string{"node2", "node3"},
	)

	if node.ID() != "node1" {
		t.Fatalf("expected node ID to be 'node1', got %q", node.ID())
	}
	if node.State() != StateFollower {
		t.Fatalf("expected node state to be %q, got %q", StateFollower, node.State())
	}
	if node.CurrentTerm() != 0 {
		t.Fatalf("expected current term to be 0, got %d", node.CurrentTerm())
	}
	if node.VotedFor() != "" {
		t.Fatalf("expected voted for to be empty, got %q", node.VotedFor())
	}
	if node.CommitIndex() != 0 {
		t.Fatalf("expected commit index to be 0, got %d", node.CommitIndex())
	}
	if node.LastApplied() != 0 {
		t.Fatalf("expected last applied to be 0, got %d", node.LastApplied())
	}
	if node.LastLogIndex() != 0 {
		t.Fatalf("expected last log index to be 0, got %d", node.LastLogIndex())
	}
	if node.LastLogTerm() != 0 {
		t.Fatalf("expected last log term to be 0, got %d", node.LastLogTerm())
	}
}

func TestAppendEntry(t *testing.T) {
	node := newTestNode(t,
		"node1",
		nil,
	)

	entry, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "x",
		Value: "10",
	})

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if entry.Index != 1 {
		t.Fatalf("expected index to be 1, got %d", entry.Index)
	}
	if entry.Term != 0 {
		t.Fatalf("expected term to be 0, got %d", entry.Term)
	}

	if entry.Command.Type != CommandPut {
		t.Fatalf("expected command type to be %q, got %q", CommandPut, entry.Command.Type)
	}
	if entry.Command.Key != "x" {
		t.Fatalf("expected key to be 'x', got %q", entry.Command.Key)
	}
	if entry.Command.Value != "10" {
		t.Fatalf("expected value to be '10', got %q", entry.Command.Value)
	}

	secondEntry, err := node.appendEntry(Command{
		Type: CommandDelete,
		Key:  "x",
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if secondEntry.Index != 2 {
		t.Fatalf("expected index to be 2, got %d", secondEntry.Index)
	}
	if secondEntry.Term != 0 {
		t.Fatalf("expected term to be 0, got %d", secondEntry.Term)
	}
	if secondEntry.Command.Type != CommandDelete {
		t.Fatalf("expected command type to be %q, got %q", CommandDelete, secondEntry.Command.Type)
	}
	if secondEntry.Command.Key != "x" {
		t.Fatalf("expected key to be 'x', got %q", secondEntry.Command.Key)
	}
	if secondEntry.Command.Value != "" {
		t.Fatalf("expected value to be empty, got %q", secondEntry.Command.Value)
	}

	if node.LastLogIndex() != 2 {
		t.Fatalf("expected last log index to be 2, got %d", node.LastLogIndex())
	}
}

func TestAppendInvalidCommand(t *testing.T) {
	node := newTestNode(t,
		"node1",
		nil,
	)

	_, err := node.appendEntry(Command{
		Type: CommandPut,
		Key:  "",
	})
	if err == nil {
		t.Fatalf("expected empty key error and to be rejected, got nil")
	}

	if node.LastLogIndex() != 0 {
		t.Fatalf("expected last log index to be 0, got %d", node.LastLogIndex())
	}
}

func TestAppendDeleteWithValue(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	_, err := node.appendEntry(Command{
		Type:  CommandDelete,
		Key:   "x",
		Value: "10",
	})

	if err == nil {
		t.Fatal("expected DELETE command with value to be rejected")
	}

	if node.LastLogIndex() != 0 {
		t.Fatalf(
			"expected last log index 0, got %d",
			node.LastLogIndex(),
		)
	}
}

func TestNewNodeCopiesPeers(t *testing.T) {
	peers := []string{"node2", "node3"}
	node := newTestNode(t, "node1", peers)

	// Verify NewNode copied the original slice.
	peers[0] = "modified"

	nodePeers := node.Peers()

	if nodePeers[0] != "node2" {
		t.Fatalf("expected peer %q, got %q", "node2", nodePeers[0])
	}

	// Verify Peers returns a defensive copy.
	nodePeers[0] = "changed-again"

	freshPeers := node.Peers()

	if freshPeers[0] != "node2" {
		t.Fatalf(
			"expected internal peer to remain %q, got %q",
			"node2",
			freshPeers[0],
		)
	}
}

func TestLogEntriesReturnsCopy(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	_, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "x",
		Value: "10",
	})
	if err != nil {
		t.Fatal(err)
	}

	entries := node.LogEntries()
	entries[0].Command.Value = "modified"

	freshEntries := node.LogEntries()

	if freshEntries[0].Command.Value != "10" {
		t.Fatalf(
			"expected internal value %q, got %q",
			"10",
			freshEntries[0].Command.Value,
		)
	}
}
