package statemachine

import (
	"path/filepath"
	"testing"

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
