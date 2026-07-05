package transport

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/wal"
)

func TestGRPCServerRecovery(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "wal.log")

	firstServer := NewGRPCServer(kv.NewStore(), wal.NewWAL(filename))

	ctx := context.Background()
	
	if _, err := firstServer.Put(ctx, &api.PutRequest{
		Key: "x",
		Value: "10",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := firstServer.Put(ctx, &api.PutRequest{
		Key: "name",
		Value: "Lucy",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := firstServer.Put(ctx, &api.PutRequest{
		Key: "y",
		Value: "20",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := firstServer.Delete(ctx, &api.DeleteRequest{
		Key: "y",
	}); err != nil {
		t.Fatal(err)
	}

	
	secondServer := NewGRPCServer(kv.NewStore(), wal.NewWAL(filename))

	if err := secondServer.Recover(); err != nil {
		t.Fatal(err)
	}

	xResp, err := secondServer.Get(ctx, &api.GetRequest{
		Key: "x",
	})
	if err != nil {
		t.Fatal(err)
	}

	if !xResp.Exists {
		t.Fatal("expected x to be recovered")
	}
	
	if xResp.GetValue() != "10" {
		t.Fatalf("expected %q, got %q", "10", xResp.GetValue())
	}

	nameResp, err := secondServer.Get(ctx, &api.GetRequest{
		Key: "name",
	})
	if err != nil {
		t.Fatal(err)
	}

	if !nameResp.Exists {
		t.Fatal("expected name to be recovered")
	}

	if nameResp.GetValue() != "Lucy" {
		t.Fatalf("expected %q, got %q", "Lucy", nameResp.GetValue())
	}

	yResp, err := secondServer.Get(ctx, &api.GetRequest{
		Key: "y",
	})
	if err != nil {
		t.Fatal(err)
	}

	if yResp.Exists {
		t.Fatal("expected y to be remaining deleted after recovery")
	}

	if yResp.GetValue() != "" {
		t.Fatalf("expected %q, got %q", "", yResp.GetValue())
	}

	records, err := secondServer.wal.Replay()
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 4 {
		t.Fatalf("expected 4 WAL records after recovery, got %d", len(records))
	}
}
