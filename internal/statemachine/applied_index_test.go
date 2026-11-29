package statemachine

import (
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

func TestApplyAtIgnoresIndexCoveredByInstalledSnapshot(t *testing.T) {
	source := NewKVStateMachine(kv.NewStore(), wal.NewWAL(filepath.Join(t.TempDir(), "source.log")))
	if err := source.ApplyAt(5, 1, raft.Command{Type: raft.CommandPut, Key: "k", Value: "new"}); err != nil {
		t.Fatal(err)
	}
	data, err := source.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	walLog := wal.NewWAL(filepath.Join(t.TempDir(), "wal.log"))
	store := kv.NewStore()
	machine := NewKVStateMachine(store, walLog)
	if err := machine.InstallSnapshot(5, data); err != nil {
		t.Fatal(err)
	}
	// Entry 3 was already in flight when the snapshot at 5 was installed.
	if err := machine.ApplyAt(3, 1, raft.Command{Type: raft.CommandPut, Key: "k", Value: "old"}); err != nil {
		t.Fatalf("ApplyAt(covered) error = %v", err)
	}
	if value, _ := store.Get("k"); value != "new" {
		t.Fatalf("store k = %q, want %q (covered entry overwrote snapshot state)", value, "new")
	}
	if records, err := walLog.Replay(); err != nil || len(records) != 0 {
		t.Fatalf("WAL records = %q, %v; want none for a covered entry", records, err)
	}
	if got := machine.AppliedIndex(); got != 5 {
		t.Fatalf("AppliedIndex() = %d, want 5", got)
	}

	if err := machine.ApplyAt(6, 1, raft.Command{Type: raft.CommandDelete, Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Get("k"); ok || machine.AppliedIndex() != 6 {
		t.Fatalf("entry 6 not applied: exists=%t applied=%d", ok, machine.AppliedIndex())
	}
}

func TestRecoverAfterRestoresAppliedIndexFromWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	machine := NewKVStateMachine(kv.NewStore(), wal.NewWAL(path))
	for i := uint64(1); i <= 3; i++ {
		if err := machine.ApplyAt(i, 1, raft.Command{Type: raft.CommandPut, Key: "k", Value: "v"}); err != nil {
			t.Fatal(err)
		}
	}
	recovered := NewKVStateMachine(kv.NewStore(), wal.NewWAL(path))
	if err := recovered.RecoverAfter(0); err != nil {
		t.Fatal(err)
	}
	if got := recovered.AppliedIndex(); got != 3 {
		t.Fatalf("AppliedIndex() after recovery = %d, want 3", got)
	}
}
