package statemachine

import (
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

func TestSnapshotRestorePreservesDataAndRequestIDs(t *testing.T) {
	machine := NewKVStateMachine(kv.NewStore(), wal.NewWAL(filepath.Join(t.TempDir(), "wal.log")))
	if err := machine.ApplyAt(1, 1, raft.Command{RequestID: "one", Type: raft.CommandPut, Key: "name", Value: "Karthik"}); err != nil {
		t.Fatal(err)
	}
	data, err := machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	store := kv.NewStore()
	restored := NewKVStateMachine(store, wal.NewWAL(filepath.Join(t.TempDir(), "wal.log")))
	if err := restored.RestoreSnapshot(data); err != nil {
		t.Fatal(err)
	}
	if value, ok := store.Get("name"); !ok || value != "Karthik" {
		t.Fatalf("restored value = %q, %t", value, ok)
	}
	if err := restored.ApplyAt(2, 1, raft.Command{RequestID: "one", Type: raft.CommandPut, Key: "name", Value: "changed"}); err != nil {
		t.Fatal(err)
	}
	if value, _ := store.Get("name"); value != "Karthik" {
		t.Fatalf("duplicate request changed value to %q", value)
	}
}

func TestInstallSnapshotResetsSupersededWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	source := NewKVStateMachine(kv.NewStore(), wal.NewWAL(filepath.Join(t.TempDir(), "source-wal.log")))
	if err := source.ApplyAt(5, 2, raft.Command{Type: raft.CommandPut, Key: "snapshot", Value: "value"}); err != nil {
		t.Fatal(err)
	}
	data, err := source.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	store := kv.NewStore()
	machine := NewKVStateMachine(store, wal.NewWAL(path))
	if err := machine.ApplyAt(4, 2, raft.Command{Type: raft.CommandPut, Key: "conflicting", Value: "old"}); err != nil {
		t.Fatal(err)
	}
	if err := machine.InstallSnapshot(5, data); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Get("conflicting"); ok {
		t.Fatal("installed snapshot retained state from a superseded WAL entry")
	}

	recoveredStore := kv.NewStore()
	recovered := NewKVStateMachine(recoveredStore, wal.NewWAL(path))
	if err := recovered.RestoreSnapshot(data); err != nil {
		t.Fatal(err)
	}
	if err := recovered.RecoverAfter(5); err != nil {
		t.Fatal(err)
	}
	if _, ok := recoveredStore.Get("conflicting"); ok {
		t.Fatal("restart replayed a superseded WAL entry")
	}
	if value, ok := recoveredStore.Get("snapshot"); !ok || value != "value" {
		t.Fatalf("snapshot value = %q, %t", value, ok)
	}
}

func TestRecoverAfterSkipsCompactedIndexedRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	machine := NewKVStateMachine(kv.NewStore(), wal.NewWAL(path))
	if err := machine.ApplyAt(1, 1, raft.Command{Type: raft.CommandPut, Key: "old", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	if err := machine.ApplyAt(2, 1, raft.Command{Type: raft.CommandPut, Key: "new", Value: "2"}); err != nil {
		t.Fatal(err)
	}

	store := kv.NewStore()
	recovered := NewKVStateMachine(store, wal.NewWAL(path))
	if err := recovered.RecoverAfter(1); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Get("old"); ok {
		t.Fatal("compacted WAL record was replayed")
	}
	if value, ok := store.Get("new"); !ok || value != "2" {
		t.Fatalf("post-snapshot value = %q, %t", value, ok)
	}
}
