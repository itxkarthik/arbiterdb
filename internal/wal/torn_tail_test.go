package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReplayTruncatesTornFinalRecord(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "wal.log")
	if err := os.WriteFile(filename, []byte("one\ntwo\n{\"index\":3,\"te"), 0o644); err != nil {
		t.Fatal(err)
	}
	w := NewWAL(filename)

	records, err := w.Replay()
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("Replay() = %q, want 2 records", records)
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "one\ntwo\n" {
		t.Fatalf("file after replay = %q, want torn tail removed", data)
	}

	if err := w.Append("three"); err != nil {
		t.Fatal(err)
	}
	records, err = w.Replay()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 || records[2] != "three" {
		t.Fatalf("Replay() after append = %q, want [one two three]", records)
	}
}

func TestReplayTruncatesFileWithOnlyTornRecord(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "wal.log")
	if err := os.WriteFile(filename, []byte("{\"ind"), 0o644); err != nil {
		t.Fatal(err)
	}
	records, err := NewWAL(filename).Replay()
	if err != nil || len(records) != 0 {
		t.Fatalf("Replay() = %q, %v; want no records and no error", records, err)
	}
	info, err := os.Stat(filename)
	if err != nil || info.Size() != 0 {
		t.Fatalf("file after replay: %v, %v; want size 0", info, err)
	}
}
