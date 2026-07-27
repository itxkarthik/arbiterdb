package statemachine

import (
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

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