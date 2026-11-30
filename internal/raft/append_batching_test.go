package raft

import (
	"context"
	"testing"
)

func testLog(terms ...uint64) []LogEntry {
	log := make([]LogEntry, len(terms))
	for i, term := range terms {
		log[i] = LogEntry{Index: uint64(i + 1), Term: term, Command: Command{Type: CommandNoop}}
	}
	return log
}

// A follower holding stale entries past PrevLogIndex must not commit them on
// an empty heartbeat: the request only verified the log up to PrevLogIndex (#9).
func TestHeartbeatDoesNotCommitUnverifiedFollowerEntries(t *testing.T) {
	follower := newTestNode(t, "node2", []string{"node1"})
	follower.mu.Lock()
	follower.currentTerm = 3
	follower.log = testLog(1, 1, 2, 2, 2) // 3..5 are from a deposed term-2 leader
	follower.mu.Unlock()

	response := follower.HandleAppendEntries(AppendEntriesRequest{
		Term: 3, LeaderID: "node1", PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 5,
	})
	if !response.Success {
		t.Fatalf("heartbeat rejected: %+v", response)
	}
	if got := follower.CommitIndex(); got != 2 {
		t.Fatalf("commitIndex = %d, want 2 (entries 3..5 were not verified)", got)
	}
}

// replicationPair wires a leader to a follower in-process and counts RPCs.
func replicationPair(t *testing.T, leaderLog, followerLog []LogEntry, leaderTerm uint64) (leader, follower *Node, calls *int, maxBatch *int) {
	t.Helper()
	follower = newTestNode(t, "node2", []string{"node1"})
	follower.mu.Lock()
	follower.log = followerLog
	follower.mu.Unlock()

	leader = newTestNode(t, "node1", []string{"node2"})
	calls, maxBatch = new(int), new(int)
	leader.appendEntriesTransport = appendEntriesTransportFunc(func(_ context.Context, _ string, request AppendEntriesRequest) (AppendEntriesResponse, error) {
		*calls++
		*maxBatch = max(*maxBatch, len(request.Entries))
		return follower.HandleAppendEntries(request), nil
	})
	if _, err := leader.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := leader.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	leader.mu.Lock()
	leader.currentTerm = leaderTerm
	leader.log = leaderLog
	leader.nextIndex["node2"] = uint64(len(leaderLog)) + 1
	leader.mu.Unlock()
	return leader, follower, calls, maxBatch
}

// A far-behind follower catches up in bounded batches within one round (#9).
func TestLaggingFollowerCatchesUpInBoundedBatches(t *testing.T) {
	const total = 2000
	terms := make([]uint64, total)
	for i := range terms {
		terms[i] = 1
	}
	leader, follower, calls, maxBatch := replicationPair(t, testLog(terms...), nil, 1)
	leader.mu.Lock()
	leader.nextIndex["node2"] = 1
	leader.mu.Unlock()

	leader.replicateToPeer(t.Context(), "node2")
	if got := follower.LastLogIndex(); got != total {
		t.Fatalf("follower last index = %d after one round, want %d", got, total)
	}
	if *maxBatch > maxAppendEntries {
		t.Fatalf("largest batch = %d entries, want at most %d", *maxBatch, maxAppendEntries)
	}
	if want := total/maxAppendEntries + 2; *calls > want {
		t.Fatalf("catch-up took %d RPCs, want at most %d", *calls, want)
	}
}

// Conflict hints skip a whole divergent term per round trip (#9).
func TestConflictHintsSkipDivergentTerm(t *testing.T) {
	// Follower has 3 extra term-2 entries the term-3 leader never had.
	leaderLog := testLog(1, 1, 3, 3, 3, 3)
	followerLog := testLog(1, 1, 2, 2, 2)
	leader, follower, calls, _ := replicationPair(t, leaderLog, followerLog, 3)
	follower.mu.Lock()
	follower.currentTerm = 2
	follower.mu.Unlock()

	leader.replicateToPeer(t.Context(), "node2")
	got := follower.LogEntries()
	if len(got) != len(leaderLog) || got[2].Term != 3 {
		t.Fatalf("follower log = %+v, want the leader's", got)
	}
	// Without hints: 7->6->5->4->3 then success = 5 RPCs.
	if *calls > 3 {
		t.Fatalf("repair took %d RPCs, want at most 3 with conflict hints", *calls)
	}
}
