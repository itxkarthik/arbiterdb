// Package raft implements Raft consensus: leader election, log replication,
// commitment, persistence, snapshots, and non-voting learner membership.
package raft

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

// MemberRole is a cluster member's role: voter or learner.
type MemberRole string

// Member roles.
const (
	MemberVoter   MemberRole = "voter"
	MemberLearner MemberRole = "learner"
)

// Peer is another member of the cluster.
type Peer struct {
	ID      string     `json:"id"`
	Address string     `json:"address"`
	Role    MemberRole `json:"role"`
}

func normalizeMemberRole(role MemberRole) MemberRole {
	if role == "" {
		return MemberVoter
	}
	return role
}

// IsVoter reports whether p votes; an empty role means voter.
func (p Peer) IsVoter() bool { return normalizeMemberRole(p.Role) == MemberVoter }

// Membership is the membership a node persists: its own role, its peers,
// learner records and the committed voter configuration.
type Membership struct {
	SelfRole       MemberRole         `json:"self_role"`
	Peers          []Peer             `json:"peers"`
	LearnerRecords []LearnerRecord    `json:"learner_records,omitempty"`
	Configuration  VoterConfiguration `json:"voter_configuration,omitempty"`
}

// Status is a point-in-time summary of a node.
type Status struct {
	ID            string
	State         State
	Term          uint64
	LeaderID      string
	LeaderAddress string
	CommitIndex   uint64
	LastApplied   uint64
}

// Node is one Raft member. Its methods are safe for concurrent use.
type Node struct {
	mu             sync.RWMutex
	membershipGate chan struct{}

	id                          string
	selfRole                    MemberRole
	peers                       []string // Stable peer IDs; never use these as network addresses.
	peerAddresses               map[string]string
	peerRoles                   map[string]MemberRole
	learnerRecords              []LearnerRecord
	voterConfiguration          VoterConfiguration
	committedVoterConfiguration VoterConfiguration
	leaderID                    string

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
	// now is the clock for PreVote and CheckQuorum; tests replace it.
	now func() time.Time
	// lastLeaderContact is when a current leader last reached this node.
	lastLeaderContact time.Time
	// leaderSince and peerContact let a leader check it still has a quorum.
	leaderSince time.Time
	peerContact map[string]time.Time
	// readRound numbers ReadIndex requests; readAck is the newest round each
	// peer answered in this leader's term.
	readRound uint64
	readAck   map[string]uint64

	voteTransport          VoteTransport
	appendEntriesTransport AppendEntriesTransport

	nextIndex             map[string]uint64
	matchIndex            map[string]uint64
	replicationAckTerm    map[string]uint64
	replicationLocks      map[string]*peerReplicator
	replicationFailureLog map[string]time.Time

	storage         Storage
	snapshotStore   snapshot.Store
	snapshotGate    sync.Mutex
	leaderAddresses map[string]string

	applyErr   error
	runContext context.Context
	metrics    nodeMetrics
	logger     *slog.Logger

	progressCh        chan struct{}
	done              chan struct{} // closed once Run starts stopping
	applyCh           chan ApplyMsg
	appliedCh         chan AppliedMsg
	snapshotRequestCh chan SnapshotRequest
	snapshotApplyCh   chan SnapshotApplyMsg
	snapshotThreshold uint64
	// snapshotRetryIndex delays the next automatic snapshot after a failure so a
	// persistent error does not re-export the whole state on every apply.
	snapshotRetryIndex uint64
}

// NewNode returns a node with no transport, for single-node and test use.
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
	peerAddresses := make(map[string]string, len(peerCopy))
	for _, peer := range peerCopy {
		peerAddresses[peer] = peer
	}
	return newNodeWithPeerDirectory(id, peerCopy, peerAddresses, timeoutFn)
}

func newNodeWithPeerDirectory(id string, peers []string, peerAddresses map[string]string, timeoutFn electionTimeoutFunc) *Node {
	return newNodeWithMembership(id, MemberVoter, peers, peerAddresses, nil, timeoutFn)
}

func newNodeWithMembership(id string, selfRole MemberRole, peers []string, peerAddresses map[string]string, peerRoles map[string]MemberRole, timeoutFn electionTimeoutFunc) *Node {

	if timeoutFn == nil {
		timeoutFn = randomElectionTimeout
	}

	addresses := make(map[string]string, len(peerAddresses))
	roles := make(map[string]MemberRole, len(peerAddresses))
	for peerID, address := range peerAddresses {
		addresses[peerID] = address
		roles[peerID] = MemberVoter
		if peerRoles != nil {
			roles[peerID] = normalizeMemberRole(peerRoles[peerID])
		}
	}
	configuration := bootstrapVoterConfiguration(id, selfRole, addresses, roles)
	return &Node{
		id:                          id,
		voterConfiguration:          configuration,
		committedVoterConfiguration: configuration.Clone(),
		membershipGate:              make(chan struct{}, 1),
		selfRole:                    normalizeMemberRole(selfRole),
		peers:                       append([]string(nil), peers...),
		peerAddresses:               addresses,
		peerRoles:                   roles,
		state:                       StateFollower,
		log:                         make([]LogEntry, 0),
		electionResetCh:             make(chan struct{}, 1),
		electionTimeoutFn:           timeoutFn,
		now:                         time.Now,
		peerContact:                 make(map[string]time.Time),
		readAck:                     make(map[string]uint64),
		nextIndex:                   make(map[string]uint64),
		matchIndex:                  make(map[string]uint64),
		replicationAckTerm:          make(map[string]uint64),
		replicationLocks:            make(map[string]*peerReplicator),
		replicationFailureLog:       make(map[string]time.Time),
		progressCh:                  make(chan struct{}),
		done:                        make(chan struct{}),
		leaderAddresses:             make(map[string]string),
		logger:                      slog.New(slog.DiscardHandler),
	}
}

// NewNodeWithVoteTransport returns a node that can run elections but not
// replicate.
func NewNodeWithVoteTransport(id string, peers []string, storage Storage, transport VoteTransport, applyCh chan ApplyMsg, appliedCh chan AppliedMsg) (*Node, error) {
	node, err := NewNode(id, peers, storage, applyCh, appliedCh)
	if err != nil {
		return nil, err
	}
	node.voteTransport = transport
	return node, nil
}

// NewNodeWithRaftTransport returns a node whose peers are all voters.
func NewNodeWithRaftTransport(id string, peers []string, storage Storage, transport RaftTransport, applyCh chan ApplyMsg, appliedCh chan AppliedMsg) (*Node, error) {
	node, err := NewNodeWithVoteTransport(id, peers, storage, transport, applyCh, appliedCh)
	if err != nil {
		return nil, err
	}
	node.appendEntriesTransport = transport
	return node, nil
}

// NewNodeWithRaftTransportPeers creates a node with stable peer identities
// separated from their transport endpoints. The local node defaults to voter;
// peer roles are taken from the supplied directory.
func NewNodeWithRaftTransportPeers(id string, peers []Peer, storage Storage, transport RaftTransport, applyCh chan ApplyMsg, appliedCh chan AppliedMsg) (*Node, error) {
	return NewNodeWithRaftTransportMembership(id, MemberVoter, peers, storage, transport, applyCh, appliedCh)
}

// NewNodeWithRaftTransportMembership returns a node with explicit roles for
// itself and each peer.
func NewNodeWithRaftTransportMembership(id string, selfRole MemberRole, peers []Peer, storage Storage, transport RaftTransport, applyCh chan ApplyMsg, appliedCh chan AppliedMsg) (*Node, error) {
	peerIDs := make([]string, 0, len(peers))
	addresses := make(map[string]string, len(peers))
	roles := make(map[string]MemberRole, len(peers))
	for _, peer := range peers {
		if peer.ID == "" || peer.Address == "" {
			return nil, fmt.Errorf("peer ID and address are required")
		}
		if role := normalizeMemberRole(peer.Role); role != MemberVoter && role != MemberLearner {
			return nil, fmt.Errorf("invalid peer role %q", peer.Role)
		}
		if peer.ID == id {
			return nil, fmt.Errorf("node cannot include itself as a peer")
		}
		if _, exists := addresses[peer.ID]; exists {
			return nil, fmt.Errorf("duplicate peer ID %q", peer.ID)
		}
		peerIDs = append(peerIDs, peer.ID)
		addresses[peer.ID] = peer.Address
		roles[peer.ID] = normalizeMemberRole(peer.Role)
	}
	if role := normalizeMemberRole(selfRole); role != MemberVoter && role != MemberLearner {
		return nil, fmt.Errorf("invalid self role %q", selfRole)
	}
	node := newNodeWithMembership(id, selfRole, peerIDs, addresses, roles, randomElectionTimeout)
	if err := node.SetStorage(storage); err != nil {
		return nil, err
	}
	if err := node.loadOrPersistPeerDirectory(); err != nil {
		return nil, err
	}
	if applyCh == nil || appliedCh == nil {
		return nil, ErrApplyChannelUnavailable
	}
	node.applyCh = applyCh
	node.appliedCh = appliedCh
	node.voteTransport = transport
	node.appendEntriesTransport = transport
	return node, nil
}

func (n *Node) loadOrPersistPeerDirectory() error {
	storage, ok := n.storage.(membershipStorage)
	if !ok {
		n.mu.Lock()
		defer n.mu.Unlock()
		return n.recomputeVoterConfigurationLocked()
	}
	persisted, err := storage.LoadMembership()
	if errors.Is(err, ErrMembershipNotFound) {
		n.mu.Lock()
		if recomputeErr := n.recomputeVoterConfigurationLocked(); recomputeErr != nil {
			n.mu.Unlock()
			return recomputeErr
		}
		membership := n.membershipLocked()
		n.mu.Unlock()
		return storage.SaveMembership(membership)
	}
	if err != nil {
		return err
	}
	if role := normalizeMemberRole(persisted.SelfRole); role != MemberVoter && role != MemberLearner {
		return fmt.Errorf("invalid persisted self role %q", persisted.SelfRole)
	}
	addresses := make(map[string]string, len(persisted.Peers))
	roles := make(map[string]MemberRole, len(persisted.Peers))
	peerIDs := make([]string, 0, len(persisted.Peers))
	for _, peer := range persisted.Peers {
		if peer.ID == "" || peer.Address == "" || peer.ID == n.id {
			return fmt.Errorf("invalid persisted peer directory")
		}
		if _, exists := addresses[peer.ID]; exists {
			return fmt.Errorf("duplicate persisted peer ID %q", peer.ID)
		}
		role := normalizeMemberRole(peer.Role)
		if role != MemberVoter && role != MemberLearner {
			return fmt.Errorf("invalid persisted peer role %q", peer.Role)
		}
		addresses[peer.ID] = peer.Address
		roles[peer.ID] = role
		peerIDs = append(peerIDs, peer.ID)
	}
	n.mu.Lock()
	n.selfRole = normalizeMemberRole(persisted.SelfRole)
	n.learnerRecords = append([]LearnerRecord(nil), persisted.LearnerRecords...)
	if len(persisted.Configuration.OldVoters) == 0 {
		n.committedVoterConfiguration = bootstrapVoterConfiguration(n.id, n.selfRole, addresses, roles)
	} else {
		if err := persisted.Configuration.Validate(); err != nil {
			n.mu.Unlock()
			return fmt.Errorf("invalid persisted voter configuration: %w", err)
		}
		n.committedVoterConfiguration = persisted.Configuration.Clone()
	}
	n.voterConfiguration = n.committedVoterConfiguration.Clone()
	n.peers = peerIDs
	n.peerAddresses = addresses
	n.peerRoles = roles
	if err := n.recomputeVoterConfigurationLocked(); err != nil {
		n.mu.Unlock()
		return fmt.Errorf("recover voter configuration from log: %w", err)
	}
	n.mu.Unlock()
	return nil
}

// SetLogger sets where the node logs its events; nil discards them.
func (n *Node) SetLogger(logger *slog.Logger) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.logger = cmp.Or(logger, slog.New(slog.DiscardHandler))
}

// logEventLocked logs event with the node's identity and term; attrs are
// alternating keys and values, as for slog.
func (n *Node) logEventLocked(event string, attrs ...any) {
	n.logger.Info(event, append([]any{"node", n.id, "state", n.state.String(), "term", n.currentTerm}, attrs...)...)
}

// ID returns the node's identifier.
func (n *Node) ID() string {
	return n.id
}

// Status returns a summary of the node's current state.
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

// Peers returns the identifiers of the other members.
func (n *Node) Peers() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return append([]string(nil), n.peers...)
}

// LeaderID returns the leader this node last heard from, or "" if unknown.
func (n *Node) LeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.leaderID
}

// SetSnapshotThreshold makes the node snapshot once this many entries have
// been applied since the last snapshot; 0 turns automatic snapshots off.
func (n *Node) SetSnapshotThreshold(threshold uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.snapshotThreshold = threshold
}

// SetSnapshotRequestChannel sets where the node asks the state machine for
// snapshot data.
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

// SetSnapshotStore sets where snapshots are saved and loaded.
func (n *Node) SetSnapshotStore(store snapshot.Store) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.snapshotStore = store
}

// SetLeaderAddresses maps member IDs to the client addresses that redirects
// name.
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

func (n *Node) peerAddressLocked(peerID string) string {
	return n.peerAddresses[peerID]
}

func (n *Node) peerAddress(peerID string) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.peerAddressLocked(peerID)
}

// PeerDirectory returns the other members with their addresses and roles.
func (n *Node) PeerDirectory() []Peer {
	return n.Membership().Peers
}

// Membership returns a copy of the node's current membership.
func (n *Node) Membership() Membership {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.membershipLocked()
}

func (n *Node) membershipLocked() Membership {
	peers := make([]Peer, 0, len(n.peers))
	for _, peerID := range n.peers {
		peers = append(peers, Peer{ID: peerID, Address: n.peerAddresses[peerID], Role: n.peerRoles[peerID]})
	}
	return Membership{SelfRole: n.selfRole, Peers: peers, LearnerRecords: append([]LearnerRecord(nil), n.learnerRecords...), Configuration: n.committedVoterConfiguration.Clone()}
}

// IsVoter reports whether this node is a voter in the active configuration.
func (n *Node) IsVoter() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return configurationContains(n.voterConfiguration, n.id)
}

func (n *Node) voterPeerIDsLocked() []string {
	members := make(map[string]bool, len(n.voterConfiguration.OldVoters)+len(n.voterConfiguration.NewVoters))
	for _, id := range n.voterConfiguration.OldVoters {
		members[id] = true
	}
	if n.voterConfiguration.Joint {
		for _, id := range n.voterConfiguration.NewVoters {
			members[id] = true
		}
	}
	voters := make([]string, 0, len(members))
	for _, peerID := range n.peers {
		if peerID != n.id && members[peerID] {
			voters = append(voters, peerID)
		}
	}
	return voters
}

// NotLeaderError returns an error naming the known leader, for redirects.
func (n *Node) NotLeaderError() *NotLeaderError {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return &NotLeaderError{LeaderID: n.leaderID, LeaderAddress: n.leaderAddressLocked()}
}

// State returns whether the node is a follower, candidate or leader.
func (n *Node) State() State {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

// CurrentTerm returns the node's current term.
func (n *Node) CurrentTerm() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentTerm
}

// VotedFor returns the candidate this node voted for in the current term.
func (n *Node) VotedFor() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.votedFor
}

// CommitIndex returns the highest index known to be committed.
func (n *Node) CommitIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.commitIndex
}

// LastApplied returns the highest index applied to the state machine.
func (n *Node) LastApplied() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.lastApplied
}
