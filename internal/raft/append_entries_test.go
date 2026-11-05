package raft

import "testing"

func TestHandleAppendEntriesAcceptsHeartbeat(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	response := node.HandleAppendEntries(
		AppendEntriesRequest{
			Term:         1,
			LeaderID:     "node2",
			PrevLogIndex: 0,
			PrevLogTerm:  0,
		},
	)

	if !response.Success {
		t.Fatal("expected heartbeat to succeed")
	}

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.LeaderID() != "node2" {
		t.Fatalf(
			"expected leader ID %q, got %q",
			"node2",
			node.LeaderID(),
		)
	}

	// Same-term transition preserves the previous vote.
	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected vote %q to be preserved, got %q",
			"node1",
			node.VotedFor(),
		)
	}

	select {
	case <-node.electionResetCh:
	default:
		t.Fatal("expected heartbeat to reset election timer")
	}
}

func TestHandleAppendEntriesRejectsStaleTerm(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	response := node.HandleAppendEntries(
		AppendEntriesRequest{
			Term:     1,
			LeaderID: "node2",
		},
	)

	if response.Success {
		t.Fatal("expected stale heartbeat to be rejected")
	}

	if response.Term != 2 {
		t.Fatalf(
			"expected response term 2, got %d",
			response.Term,
		)
	}

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state %q, got %q",
			StateCandidate,
			node.State(),
		)
	}

	select {
	case <-node.electionResetCh:
		t.Fatal("stale heartbeat must not reset election timer")
	default:
	}
}

func TestAppendEntriesRejectsMissingPreviousEntry(
	t *testing.T,
) {
	node := newTestNode(t, "node1", nil)

	response := node.HandleAppendEntries(
		AppendEntriesRequest{
			Term:         1,
			LeaderID:     "node2",
			PrevLogIndex: 4,
			PrevLogTerm:  1,
		},
	)

	if response.Success {
		t.Fatal(
			"expected missing previous entry to be rejected",
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected term 1, got %d",
			node.CurrentTerm(),
		)
	}

	if node.LeaderID() != "node2" {
		t.Fatalf(
			"expected known leader %q, got %q",
			"node2",
			node.LeaderID(),
		)
	}
}

func TestAppendEntriesReplacesConflictingSuffix(
	t *testing.T,
) {
	node := newTestNode(t, "node1", nil)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "x",
		Value: "10",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "y",
		Value: "20",
	}); err != nil {
		t.Fatal(err)
	}

	response := node.HandleAppendEntries(
		AppendEntriesRequest{
			Term:         3,
			LeaderID:     "node2",
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			Entries: []LogEntry{
				{
					Index: 2,
					Term:  3,
					Command: Command{
						Type:  CommandPut,
						Key:   "y",
						Value: "30",
					},
				},
			},
		},
	)

	if !response.Success {
		t.Fatal("expected AppendEntries to succeed")
	}

	entries := node.LogEntries()

	if len(entries) != 2 {
		t.Fatalf(
			"expected 2 entries, got %d",
			len(entries),
		)
	}

	if entries[1].Term != 3 {
		t.Fatalf(
			"expected replacement term 3, got %d",
			entries[1].Term,
		)
	}

	if entries[1].Command.Value != "30" {
		t.Fatalf(
			"expected replacement value %q, got %q",
			"30",
			entries[1].Command.Value,
		)
	}
}

func TestAppendEntriesCapsCommitIndexAtLastLogIndex(
	t *testing.T,
) {
	node := newTestNode(t, "node1", nil)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "x",
		Value: "10",
	}); err != nil {
		t.Fatal(err)
	}

	response := node.HandleAppendEntries(
		AppendEntriesRequest{
			Term:         2,
			LeaderID:     "node2",
			PrevLogIndex: 1,
			PrevLogTerm:  1,
			LeaderCommit: 100,
		},
	)

	if !response.Success {
		t.Fatal("expected AppendEntries to succeed")
	}

	if node.CommitIndex() != 1 {
		t.Fatalf(
			"expected commit index 1, got %d",
			node.CommitIndex(),
		)
	}
}
