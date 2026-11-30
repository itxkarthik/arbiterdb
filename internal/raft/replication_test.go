package raft

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type noopStateMachine struct{}

type appendEntriesTransportFunc func(
	ctx context.Context,
	peer string,
	request AppendEntriesRequest,
) (AppendEntriesResponse, error)

func (noopStateMachine) Apply(command Command) error {
	return nil
}

func attachTestStateMachine(
	t *testing.T,
	node *Node,
) {
	t.Helper()

	startTestApplication(t, node, noopStateMachine{})
}

func (f appendEntriesTransportFunc) AppendEntries(
	ctx context.Context,
	peer string,
	request AppendEntriesRequest,
) (AppendEntriesResponse, error) {
	return f(ctx, peer, request)
}

func TestBecomeLeaderInitializesReplicationState(
	t *testing.T,
) {
	node := newTestNode(t,
		"node1",
		[]string{"node2", "node3"},
	)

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

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	node.mu.RLock()
	defer node.mu.RUnlock()

	for _, peer := range node.peers {
		if node.nextIndex[peer] != 2 {
			t.Fatalf(
				"peer %q: expected nextIndex 2, got %d",
				peer,
				node.nextIndex[peer],
			)
		}

		if node.matchIndex[peer] != 0 {
			t.Fatalf(
				"peer %q: expected matchIndex 0, got %d",
				peer,
				node.matchIndex[peer],
			)
		}

		if node.replicationLocks[peer] == nil {
			t.Fatalf(
				"peer %q: expected replication lock",
				peer,
			)
		}
	}
}

func TestSingleNodeProposalCommitsImmediately(
	t *testing.T,
) {
	node := newTestNode(t, "node1", nil)

	attachTestStateMachine(t, node)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	entry, err := node.Propose(
		context.Background(),
		Command{
			Type:  CommandPut,
			Key:   "x",
			Value: "10",
		},
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if entry.Index != 1 {
		t.Fatalf(
			"expected entry index 1, got %d",
			entry.Index,
		)
	}

	if node.CommitIndex() != 1 {
		t.Fatalf(
			"expected commit index 1, got %d",
			node.CommitIndex(),
		)
	}
	if node.LastApplied() != 1 {
		t.Fatalf(
			"expected last applied index 1, got %d",
			node.LastApplied(),
		)
	}
}

func TestProposalCommitsAfterMajorityReplication(
	t *testing.T,
) {
	node := newTestNode(t,
		"node1",
		[]string{"node2", "node3"},
	)

	attachTestStateMachine(t, node)

	transport := appendEntriesTransportFunc(
		func(
			ctx context.Context,
			peer string,
			request AppendEntriesRequest,
		) (AppendEntriesResponse, error) {
			if peer == "node2" {
				return AppendEntriesResponse{
					Term:    request.Term,
					Success: true,
				}, nil
			}

			return AppendEntriesResponse{},
				errors.New("node3 unavailable")
		},
	)

	node.appendEntriesTransport = transport

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	entry, err := node.Propose(
		context.Background(),
		Command{
			Type:  CommandPut,
			Key:   "x",
			Value: "10",
		},
	)
	if err != nil {
		t.Fatalf("expected commit, got %v", err)
	}

	if node.CommitIndex() != entry.Index {
		t.Fatalf(
			"expected commit index %d, got %d",
			entry.Index,
			node.CommitIndex(),
		)
	}

	if node.LastApplied() != entry.Index {
		t.Fatalf(
			"expected last applied index %d, got %d",
			entry.Index,
			node.LastApplied(),
		)
	}

	node.mu.RLock()
	defer node.mu.RUnlock()

	if node.matchIndex["node2"] != entry.Index {
		t.Fatalf(
			"expected node2 matchIndex %d, got %d",
			entry.Index,
			node.matchIndex["node2"],
		)
	}

	if node.nextIndex["node2"] != entry.Index+1 {
		t.Fatalf(
			"expected node2 nextIndex %d, got %d",
			entry.Index+1,
			node.nextIndex["node2"],
		)
	}
}

func TestProposalTimesOutWithoutMajority(
	t *testing.T,
) {
	node := newTestNode(t,
		"node1",
		[]string{"node2", "node3"},
	)

	attachTestStateMachine(t, node)

	node.appendEntriesTransport =
		appendEntriesTransportFunc(
			func(
				ctx context.Context,
				peer string,
				request AppendEntriesRequest,
			) (AppendEntriesResponse, error) {
				return AppendEntriesResponse{
					Term:    request.Term,
					Success: false,
				}, nil
			},
		)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		75*time.Millisecond,
	)
	defer cancel()

	entry, err := node.Propose(
		ctx,
		Command{
			Type:  CommandPut,
			Key:   "x",
			Value: "10",
		},
	)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf(
			"expected deadline exceeded, got %v",
			err,
		)
	}

	if entry.Index != 1 {
		t.Fatalf(
			"expected entry index 1, got %d",
			entry.Index,
		)
	}

	if node.CommitIndex() != 0 {
		t.Fatalf(
			"expected commit index 0, got %d",
			node.CommitIndex(),
		)
	}

	if node.LastApplied() != 0 {
		t.Fatalf(
			"expected lastApplied 0, got %d",
			node.LastApplied(),
		)
	}
}

func TestReplicationDecrementsNextIndexAndRetries(
	t *testing.T,
) {
	node := newTestNode(t,
		"node1",
		[]string{"node2"},
	)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "x",
		Value: "10",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "y",
		Value: "20",
	}); err != nil {
		t.Fatal(err)
	}

	node.mu.Lock()
	node.nextIndex["node2"] = 3
	node.mu.Unlock()

	var mu sync.Mutex
	var requests []AppendEntriesRequest

	node.appendEntriesTransport =
		appendEntriesTransportFunc(
			func(
				ctx context.Context,
				peer string,
				request AppendEntriesRequest,
			) (AppendEntriesResponse, error) {
				mu.Lock()
				requests = append(requests, request)
				requestNumber := len(requests)
				mu.Unlock()

				if requestNumber == 1 {
					return AppendEntriesResponse{
						Term:    request.Term,
						Success: false,
					}, nil
				}

				return AppendEntriesResponse{
					Term:    request.Term,
					Success: true,
				}, nil
			},
		)

	node.replicateToPeer(
		context.Background(),
		"node2",
	)

	mu.Lock()
	defer mu.Unlock()

	if len(requests) != 2 {
		t.Fatalf(
			"expected 2 requests, got %d",
			len(requests),
		)
	}

	if requests[0].PrevLogIndex != 2 {
		t.Fatalf(
			"expected first previous index 2, got %d",
			requests[0].PrevLogIndex,
		)
	}

	if requests[1].PrevLogIndex != 1 {
		t.Fatalf(
			"expected second previous index 1, got %d",
			requests[1].PrevLogIndex,
		)
	}

	if len(requests[1].Entries) != 1 {
		t.Fatalf(
			"expected retry to send 1 entry, got %d",
			len(requests[1].Entries),
		)
	}

	if requests[1].Entries[0].Index != 2 {
		t.Fatalf(
			"expected retry entry index 2, got %d",
			requests[1].Entries[0].Index,
		)
	}
}

func TestLeaderDoesNotCommitOldTermEntryDirectly(
	t *testing.T,
) {
	node := newTestNode(t,
		"node1",
		[]string{"node2", "node3"},
	)

	node.mu.Lock()

	node.state = StateLeader
	node.currentTerm = 2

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

	node.matchIndex = map[string]uint64{
		"node2": 1,
		"node3": 1,
	}

	node.advanceCommitIndexLocked()

	if node.commitIndex != 0 {
		node.mu.Unlock()

		t.Fatalf(
			"expected old-term entry not to commit directly, got %d",
			node.commitIndex,
		)
	}

	node.log = append(
		node.log,
		LogEntry{
			Index: 2,
			Term:  2,
			Command: Command{
				Type:  CommandPut,
				Key:   "y",
				Value: "20",
			},
		},
	)

	node.matchIndex["node2"] = 2

	node.advanceCommitIndexLocked()

	commitIndex := node.commitIndex

	node.mu.Unlock()

	if commitIndex != 2 {
		t.Fatalf(
			"expected current-term entry to commit at index 2, got %d",
			commitIndex,
		)
	}
}

func TestReplicationStepsDownOnHigherTerm(
	t *testing.T,
) {
	node := newTestNode(t,
		"node1",
		[]string{"node2"},
	)

	node.appendEntriesTransport =
		appendEntriesTransportFunc(
			func(
				ctx context.Context,
				peer string,
				request AppendEntriesRequest,
			) (AppendEntriesResponse, error) {
				return AppendEntriesResponse{
					Term:    5,
					Success: false,
				}, nil
			},
		)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	node.replicateToPeer(
		context.Background(),
		"node2",
	)

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.CurrentTerm() != 5 {
		t.Fatalf(
			"expected term 5, got %d",
			node.CurrentTerm(),
		)
	}
}

// A peer whose RPC blocks must not collect a queue of replication goroutines,
// and an entry proposed meanwhile goes out in the next round (#11).
func TestSlowPeerDoesNotPileUpReplicationGoroutines(t *testing.T) {
	node := newTestNode(t, "node1", []string{"node2"})
	attachTestStateMachine(t, node)
	release := make(chan struct{})
	var calls atomic.Int32
	var maxIndexSent atomic.Uint64
	node.appendEntriesTransport = appendEntriesTransportFunc(func(_ context.Context, _ string, request AppendEntriesRequest) (AppendEntriesResponse, error) {
		if calls.Add(1) == 1 {
			<-release // the first round hangs, like an unreachable peer
		}
		for _, entry := range request.Entries {
			if entry.Index > maxIndexSent.Load() {
				maxIndexSent.Store(entry.Index)
			}
		}
		return AppendEntriesResponse{Term: request.Term, Success: true}, nil
	})
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	node.sendHeartbeats()
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	baseline := runtime.NumGoroutine()

	proposed := make(chan LogEntry, 1)
	go func() {
		entry, _ := node.Propose(t.Context(), Command{Type: CommandPut, Key: "k", Value: "v"})
		proposed <- entry
	}()
	for range 40 { // two seconds of heartbeats
		node.sendHeartbeats()
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if grown := runtime.NumGoroutine() - baseline; grown > 5 {
		t.Fatalf("goroutines grew by %d while the peer was blocked", grown)
	}

	close(release)
	select {
	case entry := <-proposed:
		if maxIndexSent.Load() < entry.Index {
			t.Fatalf("entry %d was never sent (max sent %d)", entry.Index, maxIndexSent.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("proposal made during the blocked round was not delivered")
	}
}
