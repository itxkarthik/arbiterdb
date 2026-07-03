package main

import (
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

func TestRecoverStore(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "wal.log")

	firstServer := &Server{
		store: kv.NewStore(),
		wal:   wal.NewWAL(filename),
	}

	if _, err := firstServer.executeCommand("PUT x 10"); err != nil {
		t.Fatal(err)
	}

	if _, err := firstServer.executeCommand("PUT name Lucy"); err != nil {
		t.Fatal(err)
	}

	secondServer := &Server{
		store: kv.NewStore(),
		wal:   wal.NewWAL(filename),
	}

	if err := secondServer.recoverStore(); err != nil {
		t.Fatal(err)
	}

	value, ok := secondServer.store.Get("x")
	if !ok {
		t.Fatal("expected x to be recovered")
	}

	if value != "10" {
		t.Fatalf("expected %q, got %q", "10", value)
	}

	value, ok = secondServer.store.Get("name")
	if !ok {
		t.Fatal("expected name to be recovered")
	}

	if value != "Lucy" {
		t.Fatalf("expected %q, got %q", "Lucy", value)
	}
}