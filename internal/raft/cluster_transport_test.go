package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/snapshot"
)

var errTestNodeUnavailable = errors.New("test Raft Node is unavailable")

type testCluster struct {
	mu sync.RWMutex

	nodes    map[string]*Node
	machines map[string]*testKVStateMachine
	online   map[string]bool
}

type testKVStateMachine struct {
	mu sync.RWMutex

	data     map[string]string
	commands []Command
}

func newTestCluster(t testing.TB, nodeIDs ...string) *testCluster {
	t.Helper()
	cluster := &testCluster{
		nodes:    make(map[string]*Node),
		machines: make(map[string]*testKVStateMachine),
		online:   make(map[string]bool),
	}

	for _, nodeID := range nodeIDs {
		peers := make([]string, 0, len(nodeIDs))

		for _, peerID := range nodeIDs {
			if peerID != nodeID {
				peers = append(peers, peerID)
			}
		}

		machine := newTestKVStateMachine()

		node := newTestNodeWithRaftTransport(t, nodeID, peers, cluster)
		snapshotStore, err := snapshot.NewFileStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		node.SetSnapshotStore(snapshotStore)
		startTestApplication(t, node, machine)
		cluster.nodes[nodeID] = node
		cluster.machines[nodeID] = machine
		cluster.online[nodeID] = true
	}
	return cluster
}

func newTestKVStateMachine() *testKVStateMachine {
	return &testKVStateMachine{
		data: make(map[string]string),
	}
}

func (s *testKVStateMachine) Apply(command Command) error {
	if err := command.Validate(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch command.Type {
	case CommandNoop, CommandAddLearner, CommandBeginJointConfiguration, CommandFinalizeConfiguration, CommandRemoveMember:
		return nil
	case CommandPut:
		s.data[command.Key] = command.Value
	case CommandDelete:
		delete(s.data, command.Key)
	default:
		return fmt.Errorf("unknown command type: %d", command.Type)
	}
	s.commands = append(s.commands, command)
	return nil
}

func (s *testKVStateMachine) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, exists := s.data[key]
	return value, exists
}

func (s *testKVStateMachine) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.data)
}

func (s *testKVStateMachine) RestoreSnapshot(data []byte) error {
	var restored map[string]string
	if err := json.Unmarshal(data, &restored); err != nil {
		return err
	}
	if restored == nil {
		restored = make(map[string]string)
	}
	s.mu.Lock()
	s.data = restored
	s.commands = nil
	s.mu.Unlock()
	return nil
}

func (s *testKVStateMachine) Commands() []Command {
	s.mu.RLock()
	defer s.mu.RUnlock()
	commands := make([]Command, len(s.commands))
	copy(commands, s.commands)
	return commands
}

func (c *testCluster) RequestVote(ctx context.Context, peer string, request RequestVoteRequest) (RequestVoteResponse, error) {
	if err := ctx.Err(); err != nil {
		return RequestVoteResponse{}, err
	}
	target, err := c.route(request.CandidateID, peer)
	if err != nil {
		return RequestVoteResponse{}, err
	}
	return target.HandleRequestVote(request), nil
}

func (c *testCluster) AppendEntries(ctx context.Context, peer string, request AppendEntriesRequest) (AppendEntriesResponse, error) {
	if err := ctx.Err(); err != nil {
		return AppendEntriesResponse{}, err
	}
	target, err := c.route(request.LeaderID, peer)
	if err != nil {
		return AppendEntriesResponse{}, err
	}
	return target.HandleAppendEntries(request), nil
}

func (c *testCluster) InstallSnapshot(ctx context.Context, peer string, request InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	if err := ctx.Err(); err != nil {
		return InstallSnapshotResponse{}, err
	}
	target, err := c.route(request.LeaderID, peer)
	if err != nil {
		return InstallSnapshotResponse{}, err
	}
	return target.HandleInstallSnapshot(ctx, request)
}

func (c *testCluster) route(sourceID string, targetID string) (*Node, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	source, sourceExists := c.nodes[sourceID]
	if !sourceExists || source == nil {
		return nil, fmt.Errorf("source node %q not found or is nil", sourceID)
	}
	target, targetExists := c.nodes[targetID]
	if !targetExists || target == nil {
		return nil, fmt.Errorf("target node %q not found or is nil", targetID)
	}

	if !c.online[sourceID] {
		return nil, fmt.Errorf("%w: source node %q is offline", errTestNodeUnavailable, sourceID)
	}
	if !c.online[targetID] {
		return nil, fmt.Errorf("%w: target node %q is offline", errTestNodeUnavailable, targetID)
	}
	return target, nil
}

func (c *testCluster) SetOnline(nodeID string, online bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.nodes[nodeID]; !exists {
		panic(fmt.Sprintf("unknown test node: %q", nodeID))
	}
	c.online[nodeID] = online
}

func (c *testCluster) Node(nodeID string) *Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.nodes[nodeID]
}

func (c *testCluster) Machine(nodeID string) *testKVStateMachine {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.machines[nodeID]
}

var _ StateMachine = (*testKVStateMachine)(nil)
var _ RaftTransport = (*testCluster)(nil)
