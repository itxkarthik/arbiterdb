package statemachine

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

// After a snapshot at 200 is saved, the WAL keeps only later records and a
// restart from snapshot + WAL rebuilds the same state (#13).
func TestCompactWALKeepsOnlyRecordsAfterSnapshot(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "wal.log")
	machine := NewKVStateMachine(kv.NewStore(), wal.NewWAL(walPath))
	var snapshot []byte
	for index := uint64(1); index <= 250; index++ {
		if err := machine.ApplyAt(index, 1, put(fmt.Sprint("r", index), fmt.Sprint("k", index%30), fmt.Sprint(index))); err != nil {
			t.Fatal(err)
		}
		if index == 200 {
			data, err := machine.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			snapshot = data
			if err := machine.CompactWAL(200); err != nil {
				t.Fatal(err)
			}
		}
	}
	records, err := wal.NewWAL(walPath).Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 50 {
		t.Fatalf("WAL holds %d records after compaction, want 50", len(records))
	}

	restoredStore := kv.NewStore()
	restored := NewKVStateMachine(restoredStore, wal.NewWAL(walPath))
	if err := restored.RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if err := restored.RecoverAfter(200); err != nil {
		t.Fatal(err)
	}
	want, _ := machine.Snapshot()
	got, _ := restored.Snapshot()
	if string(got) != string(want) {
		t.Fatal("state rebuilt from snapshot + compacted WAL differs from the original")
	}
}
