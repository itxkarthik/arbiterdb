package transport

import (
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/raft"
)

func newTestRaftNode(t *testing.T, id string, peers []string) *raft.Node {
	t.Helper()
	storage, err := raft.NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := raft.NewNode(id, peers, storage)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func newTestRaftNodeWithTransport(t *testing.T, id string, peers []string, transport raft.RaftTransport) *raft.Node {
	t.Helper()
	storage, err := raft.NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := raft.NewNodeWithRaftTransport(id, peers, storage, transport)
	if err != nil {
		t.Fatal(err)
	}
	return node
}
