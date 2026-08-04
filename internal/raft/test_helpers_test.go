package raft

import (
	"sync"
	"testing"
)

type memoryStorage struct {
	mu          sync.Mutex
	currentTerm uint64
	votedFor    string
	entries     []LogEntry
}

var applyCh = make(chan ApplyMsg, 64)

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

func newTestNode(t *testing.T, id string, peers []string) *Node {
	t.Helper()
	node, err := NewNode(id, peers, &memoryStorage{}, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func newTestNodeWithVoteTransport(t *testing.T, id string, peers []string, transport VoteTransport) *Node {
	t.Helper()
	node, err := NewNodeWithVoteTransport(id, peers, &memoryStorage{}, transport, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func newTestNodeWithRaftTransport(t *testing.T, id string, peers []string, transport RaftTransport) *Node {
	t.Helper()
	node, err := NewNodeWithRaftTransport(id, peers, &memoryStorage{}, transport, applyCh)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func newTestNodeWithElectionTimeout(t *testing.T, id string, peers []string, timeoutFn electionTimeoutFunc) *Node {
	t.Helper()
	node := newNodeWithElectionTimeout(id, peers, timeoutFn)
	if err := node.SetStorage(&memoryStorage{}); err != nil {
		t.Fatal(err)
	}
	return node
}
