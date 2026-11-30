package raft

import (
	"context"
	"sync"
	"testing"
)

type memoryStorage struct {
	mu          sync.Mutex
	currentTerm uint64
	votedFor    string
	entries     []LogEntry
}

func (s *memoryStorage) SaveState(currentTerm uint64, votedFor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.currentTerm = currentTerm
	s.votedFor = votedFor
	return nil
}

func (s *memoryStorage) SaveLog(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append([]LogEntry(nil), entries...)
	return nil
}

func (s *memoryStorage) AppendLog(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, entries...)
	return nil
}

func (s *memoryStorage) LoadState() (uint64, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.currentTerm, s.votedFor, nil
}

func (s *memoryStorage) LoadLog() ([]LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]LogEntry(nil), s.entries...), nil
}

func newTestNode(t testing.TB, id string, peers []string) *Node {
	t.Helper()
	node, err := NewNode(id, peers, &memoryStorage{}, make(chan ApplyMsg, 64), make(chan AppliedMsg, 64))
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func newTestNodeWithVoteTransport(t testing.TB, id string, peers []string, transport VoteTransport) *Node {
	t.Helper()
	node, err := NewNodeWithVoteTransport(id, peers, &memoryStorage{}, transport, make(chan ApplyMsg, 64), make(chan AppliedMsg, 64))
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func newTestNodeWithRaftTransport(t testing.TB, id string, peers []string, transport RaftTransport) *Node {
	t.Helper()
	node, err := NewNodeWithRaftTransport(id, peers, &memoryStorage{}, transport, make(chan ApplyMsg, 64), make(chan AppliedMsg, 64))
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func newTestNodeWithElectionTimeout(t testing.TB, id string, peers []string, timeoutFn electionTimeoutFunc) *Node {
	t.Helper()
	node := newNodeWithElectionTimeout(id, peers, timeoutFn)
	if err := node.SetStorage(&memoryStorage{}); err != nil {
		t.Fatal(err)
	}
	node.applyCh = make(chan ApplyMsg, 64)
	node.appliedCh = make(chan AppliedMsg, 64)
	return node
}

type testSnapshotStateMachine interface {
	StateMachine
	Snapshot() ([]byte, error)
	RestoreSnapshot([]byte) error
}

func startTestApplication(t testing.TB, node *Node, machine StateMachine) {
	t.Helper()
	ctx := t.Context()
	snapshotRequests := make(chan SnapshotRequest, 1)
	snapshotApplies := make(chan SnapshotApplyMsg, 1)
	if _, ok := machine.(testSnapshotStateMachine); ok {
		node.SetSnapshotRequestChannel(snapshotRequests)
		node.SetSnapshotApplyChannel(snapshotApplies)
	}

	go node.runApplyLoop(ctx)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-node.applyCh:
				err := machine.Apply(msg.Command)
				select {
				case <-ctx.Done():
					return
				case node.appliedCh <- AppliedMsg{Index: msg.Index, Term: msg.Term, Err: err}:
				}
			case request := <-snapshotRequests:
				snapshotMachine, ok := machine.(testSnapshotStateMachine)
				if !ok {
					request.Result <- SnapshotResult{Err: ErrSnapshotWorkerUnavailable}
					continue
				}
				data, err := snapshotMachine.Snapshot()
				request.Result <- SnapshotResult{Data: data, Err: err}
			case request := <-snapshotApplies:
				snapshotMachine, ok := machine.(testSnapshotStateMachine)
				if !ok {
					request.Result <- ErrSnapshotWorkerUnavailable
					continue
				}
				request.Result <- snapshotMachine.RestoreSnapshot(request.Data)
			}
		}
	}()
}

// replicateToAll runs one blocking round to every peer; tests use it to
// push the log out deterministically.
func (n *Node) replicateToAll(ctx context.Context) {
	n.mu.RLock()

	if n.state != StateLeader || n.appendEntriesTransport == nil {
		n.mu.RUnlock()
		return
	}

	peers := append([]string(nil), n.peers...)
	n.mu.RUnlock()

	var wg sync.WaitGroup

	for _, peer := range peers {
		wg.Go(func() {
			n.replicateToPeer(ctx, peer)
		})
	}
	wg.Wait()
}
