package wal

import (
	"path/filepath"
	"testing"
)

func TestAppendAndReplayWAL(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "wal.log")
	w := NewWAL(filename)

	recordsToAppend := []string{
		"PUT name John",
		"PUT age 30",
		"DELETE name",
	}

	for _, record := range recordsToAppend {
		if err := w.Append(record); err != nil {
			t.Fatalf("failed to append %q: %v", record, err)
		}
	}

	records, err := w.Replay()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != len(recordsToAppend) {
		t.Fatalf("expected %d records, got %d", len(recordsToAppend), len(records))
	}

	for i, expected := range recordsToAppend {
		if records[i] != expected {
			t.Fatalf("record %d: expected %q, got %q", i, expected, records[i])
		}
	}
}

func TestReplayMissingFile(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "missing.log")
	w := NewWAL(filename)

	records, err := w.Replay()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 0 {
		t.Fatalf("expected 0 records, got %d", len(records))
	}
}

func TestAppendEmptyRecord(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "wal.log")
	w := NewWAL(filename)

	err := w.Append("")
	if err == nil {
		t.Fatal("expected error for empty WAL record")
	}
}
