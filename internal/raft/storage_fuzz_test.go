package raft

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// Any bytes in the log file either fail to load or load to a log that a
// second load reproduces and that an append extends by exactly one entry (#24).
func FuzzLoadLog(f *testing.F) {
	for _, seed := range []string{
		"",
		`{"index":1,"term":1,"command":{"type":1,"key":"a","value":"1"}}` + "\n",
		`{"index":1,"term":1,"command":{"type":1,"key":"a","value":"1"}}` + "\n" + `{"index":2,"te`,
		`[{"index":1,"term":1,"command":{"type":1,"key":"a","value":"1"}}]`,
		"\n\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		directory := t.TempDir()
		if err := os.WriteFile(filepath.Join(directory, "raft-log.json"), data, 0o644); err != nil {
			t.Fatal(err)
		}
		storage, err := NewFileStorage(directory)
		if err != nil {
			t.Fatal(err)
		}
		defer storage.Close()
		first, err := storage.LoadLog()
		if err != nil {
			return
		}
		second, err := storage.LoadLog()
		if err != nil || !reflect.DeepEqual(first, second) {
			t.Fatalf("second load = %v, %v; first = %v", second, err, first)
		}
		next := LogEntry{Index: uint64(len(first)) + 1, Term: 1, Command: Command{Type: CommandPut, Key: "k", Value: "v"}}
		if err := storage.AppendLog([]LogEntry{next}); err != nil {
			t.Fatal(err)
		}
		after, err := storage.LoadLog()
		if err != nil || !reflect.DeepEqual(after, append(first, next)) {
			t.Fatalf("after append = %v, %v; want %v plus %v", after, err, first, next)
		}
	})
}

// Any bytes in the membership file either fail to load or load to a
// membership that, once saved, reloads and saves to the same bytes (#24).
func FuzzLoadMembership(f *testing.F) {
	for _, seed := range []string{
		`{"self_role":"voter","peers":[{"id":"node2","address":"h2:1"}]}`,
		`{"self_role":"learner","peers":[],"learner_records":[{"id":"node4","address":"h4:1","index":3}]}`,
		`[{"id":"node2","address":"h2:1"}]`,
		`null`,
		`{}`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		directory := t.TempDir()
		if err := os.WriteFile(filepath.Join(directory, "raft-membership.json"), data, 0o644); err != nil {
			t.Fatal(err)
		}
		storage, err := NewFileStorage(directory)
		if err != nil {
			t.Fatal(err)
		}
		loaded, err := storage.LoadMembership()
		if err != nil {
			return
		}
		path := filepath.Join(directory, "raft-membership.json")
		if err := storage.SaveMembership(loaded); err != nil {
			t.Fatal(err)
		}
		saved, _ := os.ReadFile(path)
		reloaded, err := storage.LoadMembership()
		if err != nil {
			t.Fatalf("reload of %s: %v", saved, err)
		}
		if err := storage.SaveMembership(reloaded); err != nil {
			t.Fatal(err)
		}
		if again, _ := os.ReadFile(path); string(again) != string(saved) {
			t.Fatalf("saved %s, then %s", saved, again)
		}
	})
}
