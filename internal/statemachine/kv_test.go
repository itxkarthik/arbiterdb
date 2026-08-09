package statemachine

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

func TestKVStateMachineDeduplicatesRequestIDAcrossRecovery(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "state-machine.wal")
	requestID := "request-1"
	original := raft.Command{
		RequestID: requestID,
		Type:      raft.CommandPut,
		Key:       "name",
		Value:     "first",
	}
	duplicate := raft.Command{
		RequestID: requestID,
		Type:      raft.CommandPut,
		Key:       "name",
		Value:     "second",
	}

	firstWAL := wal.NewWAL(filename)
	firstMachine := NewKVStateMachine(kv.NewStore(), firstWAL)
	if err := firstMachine.Apply(original); err != nil {
		t.Fatalf("apply original command: %v", err)
	}
	if err := firstMachine.Apply(duplicate); err != nil {
		t.Fatalf("apply duplicate command: %v", err)
	}

	records, err := firstWAL.Replay()
	if err != nil {
		t.Fatalf("replay WAL: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected one WAL record after duplicate apply, got %d", len(records))
	}

	duplicateRecord, err := json.Marshal(duplicate)
	if err != nil {
		t.Fatalf("encode duplicate command: %v", err)
	}
	if err := firstWAL.Append(string(duplicateRecord)); err != nil {
		t.Fatalf("append duplicate WAL record: %v", err)
	}

	recoveredStore := kv.NewStore()
	recoveredWAL := wal.NewWAL(filename)
	recoveredMachine := NewKVStateMachine(recoveredStore, recoveredWAL)
	if err := recoveredMachine.Recover(); err != nil {
		t.Fatalf("recover state machine: %v", err)
	}

	if value, exists := recoveredStore.Get("name"); !exists || value != "first" {
		t.Fatalf("expected recovered value %q, got %q (exists=%t)", "first", value, exists)
	}

	if err := recoveredMachine.Apply(duplicate); err != nil {
		t.Fatalf("apply duplicate after recovery: %v", err)
	}
	if value, exists := recoveredStore.Get("name"); !exists || value != "first" {
		t.Fatalf("expected duplicate retry to preserve value %q, got %q (exists=%t)", "first", value, exists)
	}

	records, err = recoveredWAL.Replay()
	if err != nil {
		t.Fatalf("replay WAL after recovered duplicate: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected recovered duplicate retry not to append, got %d WAL records", len(records))
	}
}

func TestKVStateMachineRecovery(t *testing.T) {
	filename := filepath.Join(
		t.TempDir(),
		"state-machine.wal",
	)

	firstStore := kv.NewStore()
	firstWAL := wal.NewWAL(filename)

	firstMachine := NewKVStateMachine(
		firstStore,
		firstWAL,
	)

	commands := []raft.Command{
		{
			Type:  raft.CommandPut,
			Key:   "x",
			Value: "10",
		},
		{
			Type:  raft.CommandPut,
			Key:   "name",
			Value: "Lucy",
		},
		{
			Type:  raft.CommandPut,
			Key:   "y",
			Value: "20",
		},
		{
			Type: raft.CommandDelete,
			Key:  "y",
		},
	}

	for _, command := range commands {
		if err := firstMachine.Apply(command); err != nil {
			t.Fatalf(
				"failed to apply command: %v",
				err,
			)
		}
	}

	secondStore := kv.NewStore()
	secondWAL := wal.NewWAL(filename)

	secondMachine := NewKVStateMachine(
		secondStore,
		secondWAL,
	)

	if err := secondMachine.Recover(); err != nil {
		t.Fatalf("recovery failed: %v", err)
	}

	x, exists := secondStore.Get("x")
	if !exists {
		t.Fatal("expected x to be recovered")
	}

	if x != "10" {
		t.Fatalf(
			"expected x value %q, got %q",
			"10",
			x,
		)
	}

	name, exists := secondStore.Get("name")
	if !exists {
		t.Fatal("expected name to be recovered")
	}

	if name != "Lucy" {
		t.Fatalf(
			"expected name value %q, got %q",
			"Lucy",
			name,
		)
	}

	if _, exists := secondStore.Get("y"); exists {
		t.Fatal(
			"expected y to remain deleted after recovery",
		)
	}

	records, err := secondWAL.Replay()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 4 {
		t.Fatalf(
			"expected 4 WAL records, got %d",
			len(records),
		)
	}
}
