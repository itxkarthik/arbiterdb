package statemachine

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

// BenchmarkKVStateMachineDurableApply includes JSON encoding, WAL append,
// fsync, and the KV mutation. It intentionally measures the durable write path.
func BenchmarkKVStateMachineDurableApply(b *testing.B) {
	machine := NewKVStateMachine(
		kv.NewStore(),
		wal.NewWAL(filepath.Join(b.TempDir(), "benchmark.wal")),
	)
	command := raft.Command{Type: raft.CommandPut, Key: "key", Value: "value"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := machine.ApplyAt(uint64(i+1), 1, command); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKVStateMachineDuplicateRequest(b *testing.B) {
	machine := NewKVStateMachine(
		kv.NewStore(),
		wal.NewWAL(filepath.Join(b.TempDir(), "benchmark.wal")),
	)
	command := raft.Command{RequestID: "same-request", Type: raft.CommandPut, Key: "key", Value: "value"}
	if err := machine.ApplyAt(1, 1, command); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := machine.ApplyAt(1, 1, command); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDurableProposeSingleNode measures one client write end to end on
// disk: Raft log append, state-machine WAL append, and applied-index upkeep.
func BenchmarkDurableProposeSingleNode(b *testing.B) {
	dir := b.TempDir()
	storage, err := raft.NewFileStorage(filepath.Join(dir, "raft"))
	if err != nil {
		b.Fatal(err)
	}
	applyCh, appliedCh := make(chan raft.ApplyMsg, 1), make(chan raft.AppliedMsg, 1)
	node, err := raft.NewNode("node1", nil, storage, applyCh, appliedCh)
	if err != nil {
		b.Fatal(err)
	}
	machine := NewKVStateMachine(kv.NewStore(), wal.NewWAL(filepath.Join(dir, "wal.log")))
	go func() {
		for {
			select {
			case <-b.Context().Done():
				return
			case msg := <-applyCh:
				appliedCh <- raft.AppliedMsg{Index: msg.Index, Term: msg.Term, Err: machine.ApplyAt(msg.Index, msg.Term, msg.Command)}
			}
		}
	}()
	go func() { _ = node.Run(b.Context()) }()
	for node.State() != raft.StateLeader {
		time.Sleep(10 * time.Millisecond)
	}

	command := raft.Command{Type: raft.CommandPut, Key: "key", Value: "value"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := node.Propose(b.Context(), command); err != nil {
			b.Fatal(err)
		}
	}
}
