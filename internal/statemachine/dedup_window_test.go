package statemachine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

func withDedupWindow(t *testing.T, window uint64) {
	t.Helper()
	previous := requestDedupWindow
	requestDedupWindow = window
	t.Cleanup(func() { requestDedupWindow = previous })
}

func newTestMachine(t *testing.T) (*KVStateMachine, *kv.Store) {
	t.Helper()
	store := kv.NewStore()
	return NewKVStateMachine(store, wal.NewWAL(filepath.Join(t.TempDir(), "wal.log"))), store
}

func put(id, key, value string) raft.Command {
	return raft.Command{RequestID: id, Type: raft.CommandPut, Key: key, Value: value}
}

// The dedup set is bounded by a log-index window, retries inside the window
// are still deduplicated, and snapshots are byte-identical across replicas (#12).
func TestRequestDedupWindowBoundsSetAndKeepsRetries(t *testing.T) {
	withDedupWindow(t, 50)
	a, store := newTestMachine(t)
	b, _ := newTestMachine(t)
	for index := uint64(1); index <= 500; index++ {
		command := put(fmt.Sprintf("r%03d", index), "k", fmt.Sprint(index))
		for _, machine := range []*KVStateMachine{a, b} {
			if err := machine.ApplyAt(index, 1, command); err != nil {
				t.Fatal(err)
			}
		}
	}
	if size := len(a.appliedRequests); size > 50+5+1 {
		t.Fatalf("dedup set holds %d IDs, want about the window (50)", size)
	}

	// r480 is inside the window: a retry must not apply again.
	if err := a.ApplyAt(501, 1, put("r480", "k", "retry")); err != nil {
		t.Fatal(err)
	}
	if value, _ := store.Get("k"); value != "500" {
		t.Fatalf("retry inside window applied again: k = %q", value)
	}
	// r100 is far outside the window: it is a new request.
	if err := a.ApplyAt(502, 1, put("r100", "k", "late")); err != nil {
		t.Fatal(err)
	}
	if value, _ := store.Get("k"); value != "late" {
		t.Fatalf("expired request ID was still deduplicated: k = %q", value)
	}

	for i, command := range []raft.Command{put("r480", "k", "retry"), put("r100", "k", "late")} {
		if err := b.ApplyAt(uint64(501+i), 1, command); err != nil {
			t.Fatal(err)
		}
	}
	snapA, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	snapB, err := b.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(snapA, snapB) {
		t.Fatal("replicas at the same index produced different snapshot bytes")
	}
}

// Snapshots written before the window existed list bare IDs; they must
// survive a restart and keep deduplicating (#12).
func TestLegacySnapshotRequestIDsSurviveRestore(t *testing.T) {
	data, err := kv.NewStore().Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := json.Marshal(map[string]any{"data": data, "applied_requests": []string{"old"}})
	if err != nil {
		t.Fatal(err)
	}
	machine, store := newTestMachine(t)
	if err := machine.RestoreSnapshot(legacy); err != nil {
		t.Fatal(err)
	}
	if err := machine.RecoverAfter(40); err != nil {
		t.Fatal(err)
	}
	if err := machine.ApplyAt(41, 1, put("old", "k", "again")); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Get("k"); ok {
		t.Fatal("request ID from a legacy snapshot was applied again")
	}
}
