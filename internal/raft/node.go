package raft

import (
	"io"
	"log"
	"sync"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

type Status struct {
	ID            string
	State         State
	Term          uint64
	LeaderID      string
	LeaderAddress string
	CommitIndex   uint64
	LastApplied   uint64
}

type Node struct {
	mu sync.RWMutex

	id       string
	peers    []string
	leaderID string

	state       State
	currentTerm uint64
	votedFor    string

	log               []LogEntry
	lastIncludedIndex uint64
	lastIncludedTerm  uint64
	commitIndex       uint64
	lastApplied       uint64

	electionResetCh   chan struct{}
	electionTimeoutFn electionTimeoutFunc

	voteTransport          VoteTransport
	appendEntriesTransport AppendEntriesTransport

	nextIndex             map[string]uint64
	matchIndex            map[string]uint64
	replicationLocks      map[string]*sync.Mutex
	replicationFailureLog map[string]time.Time

	storage         Storage
	snapshotStore   snapshot.Store
	leaderAddresses map[string]string

	applyErr error
	metrics  nodeMetrics
	logger   *log.Logger

	progressCh        chan struct{}
	applyCh           chan ApplyMsg
	appliedCh         chan AppliedMsg
	snapshotRequestCh chan SnapshotRequest
	snapshotApplyCh   chan SnapshotApplyMsg
	snapshotThreshold uint64
	snapshotTriggerCh chan uint64
}

func NewNode(id string, peers []string, storage Storage, applyCh chan ApplyMsg, appliedCh chan AppliedMsg) (*Node, error) {
	if storage == nil {
		return nil, ErrStorageUnavailable
	}
	if applyCh == nil || appliedCh == nil {
		return nil, ErrApplyChannelUnavailable
	}

	node := newNodeWithElectionTimeout(id, peers, randomElectionTimeout)
	if err := node.SetStorage(storage); err != nil {
		return nil, err
	}
	node.applyCh = applyCh
	node.appliedCh = appliedCh
	return node, nil
}

func newNodeWithElectionTimeout(id string, peers []string, timeoutFn electionTimeoutFunc) *Node {
	peerCopy := append([]string(nil), peers...)

	if timeoutFn == nil {
		timeoutFn = randomElectionTimeout
	}

	return &Node{
		id:                    id,
		peers:                 peerCopy,
		state:                 StateFollower,
		log:                   make([]LogEntry, 0),
		electionResetCh:       make(chan struct{}, 1),
		electionTimeoutFn:     timeoutFn,
		nextIndex:             make(map[string]uint64),
		matchIndex:            make(map[string]uint64),
		replicationLocks:      make(map[string]*sync.Mutex),
		replicationFailureLog: make(map[string]time.Time),
		progressCh:            make(chan struct{}),
		leaderAddresses:       make(map[string]string),
		snapshotTriggerCh:     make(chan uint64, 1),
		logger:                log.New(io.Discard, "", 0),
	}
}

func NewNodeWithVoteTransport(id string, peers []string, storage Storage, transport VoteTransport, applyCh chan ApplyMsg, appliedCh chan AppliedMsg) (*Node, error) {
	node, err := NewNode(id, peers, storage, applyCh, appliedCh)
	if err != nil {
		return nil, err
	}
	node.voteTransport = transport
	return node, nil
}

func NewNodeWithRaftTransport(id string, peers []string, storage Storage, transport RaftTransport, applyCh chan ApplyMsg, appliedCh chan AppliedMsg) (*Node, error) {
	node, err := NewNodeWithVoteTransport(id, peers, storage, transport, applyCh, appliedCh)
	if err != nil {
		return nil, err
	}
	node.appendEntriesTransport = transport
	return node, nil
}

func (n *Node) SetLogger(logger *log.Logger) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if logger == nil {
		n.logger = log.New(io.Discard, "", 0)
		return
	}
	n.logger = logger
}

func (n *Node) logEventLocked(event string, details string, args ...any) {
	if n.logger == nil {
		return
	}
	prefixArgs := []any{n.id, n.state.String(), n.currentTerm, event}
	n.logger.Printf("node=%s state=%s term=%d event=%s "+details, append(prefixArgs, args...)...)
}

func (n *Node) ID() string {
	return n.id
}

func (n *Node) Status() Status {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return Status{
		ID:            n.id,
		State:         n.state,
		Term:          n.currentTerm,
		LeaderID:      n.leaderID,
		LeaderAddress: n.leaderAddressLocked(),
		CommitIndex:   n.commitIndex,
		LastApplied:   n.lastApplied,
	}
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

func (n *Node) SetSnapshotThreshold(threshold uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.snapshotThreshold = threshold
}

func (n *Node) SetSnapshotRequestChannel(requests chan SnapshotRequest) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.snapshotRequestCh = requests
}

// SetSnapshotApplyChannel supplies the serialized state-machine restore path
// used when a leader installs a snapshot on this node.
func (n *Node) SetSnapshotApplyChannel(messages chan SnapshotApplyMsg) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.snapshotApplyCh = messages
}

func (n *Node) SetSnapshotStore(store snapshot.Store) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.snapshotStore = store
}

func (n *Node) SetLeaderAddresses(addresses map[string]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.leaderAddresses = make(map[string]string, len(addresses))
	for id, address := range addresses {
		n.leaderAddresses[id] = address
	}
}

func (n *Node) leaderAddressLocked() string {
	return n.leaderAddresses[n.leaderID]
}

func (n *Node) NotLeaderError() *NotLeaderError {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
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
