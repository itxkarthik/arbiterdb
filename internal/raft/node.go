package raft

import "sync"

type Node struct {
	mu sync.RWMutex

	id       string
	peers    []string
	leaderID string

	state       State
	currentTerm uint64
	votedFor    string

	log         []LogEntry
	commitIndex uint64
	lastApplied uint64

	electionResetCh   chan struct{}
	electionTimeoutFn electionTimeoutFunc

	voteTransport          VoteTransport
	appendEntriesTransport AppendEntriesTransport

	nextIndex        map[string]uint64
	matchIndex       map[string]uint64
	replicationLocks map[string]*sync.Mutex

	stateMachine StateMachine
	storage      Storage

	applyMu  sync.Mutex
	applyErr error

	progressCh chan struct{}
}

func NewNode(id string, peers []string) *Node {
	return newNodeWithElectionTimeout(id, peers, randomElectionTimeout)
}

func newNodeWithElectionTimeout(id string, peers []string, timeoutFn electionTimeoutFunc) *Node {
	peerCopy := append([]string(nil), peers...)

	if timeoutFn == nil {
		timeoutFn = randomElectionTimeout
	}

	return &Node{
		id:                id,
		peers:             peerCopy,
		state:             StateFollower,
		log:               make([]LogEntry, 0),
		electionResetCh:   make(chan struct{}, 1),
		electionTimeoutFn: timeoutFn,
		nextIndex:         make(map[string]uint64),
		matchIndex:        make(map[string]uint64),
		replicationLocks:  make(map[string]*sync.Mutex),
		progressCh:        make(chan struct{}),
	}
}

func NewNodeWithVoteTransport(id string, peers []string, transport VoteTransport) *Node {
	node := NewNode(id, peers)
	node.voteTransport = transport

	return node
}

func NewNodeWithRaftTransport(id string, peers []string, transport RaftTransport) *Node {
	node := NewNodeWithVoteTransport(id, peers, transport)
	node.appendEntriesTransport = transport
	return node
}

func (n *Node) ID() string {
	return n.id
}

func (n *Node) Peers() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return append([]string(nil), n.peers...)
}

func (n *Node) LeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.leaderID
}

func (n *Node) State() State {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

func (n *Node) CurrentTerm() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentTerm
}

func (n *Node) VotedFor() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.votedFor
}

func (n *Node) CommitIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.commitIndex
}

func (n *Node) LastApplied() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.lastApplied
}
