package transport

import (
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/raft"
)

func newTestRaftNode(t *testing.T, id string, peers []string) *raft.Node {
	t.Helper()
	node, _, _ := newTestRaftNodeChannels(t, id, peers, nil)
	return node
}

func newTestRaftNodeWithTransport(t *testing.T, id string, peers []string, transport raft.RaftTransport) *raft.Node {
	t.Helper()
	node, _, _ := newTestRaftNodeChannels(t, id, peers, transport)
	return node
}

func newTestRaftNodeChannels(t *testing.T, id string, peers []string, transport raft.RaftTransport) (*raft.Node, chan raft.ApplyMsg, chan raft.AppliedMsg) {
	t.Helper()
	storage, err := raft.NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	applyCh := make(chan raft.ApplyMsg, 16)
	appliedCh := make(chan raft.AppliedMsg, 16)
	var node *raft.Node
	if transport == nil {
		node, err = raft.NewNode(id, peers, storage, applyCh, appliedCh)
	} else {
		node, err = raft.NewNodeWithRaftTransport(id, peers, storage, transport, applyCh, appliedCh)
	}
	if err != nil {
		t.Fatal(err)
	}
	return node, applyCh, appliedCh
}
