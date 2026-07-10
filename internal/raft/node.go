package raft

import "sync"

type Node struct {
	mu sync.RWMutex

	id    string
	peers []string

	state       State
	currentTerm uint64
	votedFor    string

	log         []LogEntry
	commitIndex uint64
	lastApplied uint64
}

func NewNode(id string, peers []string) *Node {
	peerCopy := append([]string(nil), peers...)

	return &Node{
		id:    id,
		peers: peerCopy,
		state: StateFollower,
		log:   make([]LogEntry, 0),
	}
}

func (n *Node) ID() string {
	return n.id
}

func (n *Node) Peers() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return append([]string(nil), n.peers...)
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
