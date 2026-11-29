package raft

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadLogTruncatesTornFinalRecord(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	entries := []LogEntry{
		{Index: 1, Term: 1, Command: Command{Type: CommandPut, Key: "a", Value: "1"}},
		{Index: 2, Term: 1, Command: Command{Type: CommandPut, Key: "b", Value: "2"}},
	}
	if err := storage.SaveLog(entries); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, "raft-log.json")
	file, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(`{"index":3,"te`); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()

	loaded, err := storage.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog() error = %v", err)
	}
	if len(loaded) != 2 {
		t.Fatalf("LoadLog() returned %d entries, want 2", len(loaded))
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if data[len(data)-1] != '\n' {
		t.Fatalf("log file still ends with a torn record: %q", data)
	}

	third := LogEntry{Index: 3, Term: 1, Command: Command{Type: CommandDelete, Key: "a"}}
	if err := storage.AppendLog([]LogEntry{third}); err != nil {
		t.Fatal(err)
	}
	loaded, err = storage.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog() after append error = %v", err)
	}
	if len(loaded) != 3 || loaded[2] != third {
		t.Fatalf("LoadLog() after append = %+v, want 3 entries ending with %+v", loaded, third)
	}
}

func TestLoadLogRejectsCorruptMiddleRecord(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	data := "{\"index\":1,\"term\":1,\"command\":{\"type\":1,\"key\":\"a\",\"value\":\"1\"}}\n" +
		"{\"index\":2,\"te\n" +
		"{\"index\":3,\"term\":1,\"command\":{\"type\":1,\"key\":\"c\",\"value\":\"3\"}}\n"
	if err := os.WriteFile(filepath.Join(dir, "raft-log.json"), []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.LoadLog(); err == nil {
		t.Fatal("LoadLog() succeeded on mid-file corruption, want error")
	}
}
