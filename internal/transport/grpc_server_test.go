package transport

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/statemachine"
	"github.com/itxkarthik/arbiterdb/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestGRPCServer(
	t *testing.T,
) (*GRPCServer, *kv.Store, *raft.Node) {
	t.Helper()

	store := kv.NewStore()

	walLog := wal.NewWAL(
		filepath.Join(t.TempDir(), "test.wal"),
	)

	machine := statemachine.NewKVStateMachine(
		store,
		walLog,
	)

	node, applyCh, appliedCh := newTestRaftNodeChannels(t, "node1", nil, nil)

	ctx, cancel := context.WithCancel(
		context.Background(),
	)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-applyCh:
				err := machine.Apply(msg.Command)
				select {
				case <-ctx.Done():
					return
				case appliedCh <- raft.AppliedMsg{Index: msg.Index, Term: msg.Term, Err: err}:
				}
			}
		}
	}()
	go node.Run(ctx)

	t.Cleanup(cancel)

	waitForLeader(t, node)

	return NewGRPCServer(store, node), store, node
}

func waitForLeader(
	t *testing.T,
	node *raft.Node,
) {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		if node.State() == raft.StateLeader {
			return
		}

		time.Sleep(5 * time.Millisecond)
	}

	t.Fatalf(
		"node did not become leader; state=%s term=%d",
		node.State(),
		node.CurrentTerm(),
	)
}

func TestGRPCServerPutAppliesCommittedCommand(
	t *testing.T,
) {
	server, store, _ := newTestGRPCServer(t)

	response, err := server.Put(
		context.Background(),
		&api.PutRequest{
			Key:   "name",
			Value: "Karthik",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if !response.GetSuccess() {
		t.Fatal("expected PUT to succeed")
	}

	value, exists := store.Get("name")

	if !exists {
		t.Fatal("expected key to exist")
	}

	if value != "Karthik" {
		t.Fatalf(
			"expected value %q, got %q",
			"Karthik",
			value,
		)
	}
}

func TestGRPCServerDeleteAppliesCommittedCommand(
	t *testing.T,
) {
	server, store, _ := newTestGRPCServer(t)

	if _, err := server.Put(
		context.Background(),
		&api.PutRequest{
			Key:   "name",
			Value: "Karthik",
		},
	); err != nil {
		t.Fatal(err)
	}

	response, err := server.Delete(
		context.Background(),
		&api.DeleteRequest{
			Key: "name",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if !response.GetSuccess() {
		t.Fatal("expected DELETE to succeed")
	}

	if _, exists := store.Get("name"); exists {
		t.Fatal("expected key to be deleted")
	}
}

func TestGRPCServerGetReadsAppliedValue(
	t *testing.T,
) {
	server, _, _ := newTestGRPCServer(t)

	if _, err := server.Put(
		context.Background(),
		&api.PutRequest{
			Key:   "language",
			Value: "Go",
		},
	); err != nil {
		t.Fatal(err)
	}

	response, err := server.Get(
		context.Background(),
		&api.GetRequest{
			Key: "language",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if !response.GetExists() {
		t.Fatal("expected key to exist")
	}

	if response.GetValue() != "Go" {
		t.Fatalf(
			"expected value %q, got %q",
			"Go",
			response.GetValue(),
		)
	}
}

func TestGRPCServerPutRejectsNonLeader(
	t *testing.T,
) {
	store := kv.NewStore()
	node := newTestRaftNode(t, "node1", nil)

	server := NewGRPCServer(store, node)

	_, err := server.Put(
		context.Background(),
		&api.PutRequest{
			Key:   "x",
			Value: "10",
		},
	)
	if err == nil {
		t.Fatal("expected non-leader error")
	}

	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf(
			"expected code %q, got %q",
			codes.FailedPrecondition,
			status.Code(err),
		)
	}
}

func TestGRPCServerPutRejectsInvalidKey(
	t *testing.T,
) {
	server, _, _ := newTestGRPCServer(t)

	_, err := server.Put(
		context.Background(),
		&api.PutRequest{
			Key:   "first name",
			Value: "Karthik",
		},
	)
	if err == nil {
		t.Fatal("expected invalid key error")
	}

	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf(
			"expected code %q, got %q",
			codes.InvalidArgument,
			status.Code(err),
		)
	}
}

// A command near the Raft message limit would produce an AppendEntries that
// followers reject forever, stalling every later write; cap it at the door.
func TestCommandsOverSizeLimitAreRejected(t *testing.T) {
	server, store, _ := newTestGRPCServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	over := strings.Repeat("x", MaxCommandBytes)

	for name, call := range map[string]func() error{
		"big value":      func() error { _, err := server.Put(ctx, &api.PutRequest{Key: "big", Value: over}); return err },
		"big key":        func() error { _, err := server.Put(ctx, &api.PutRequest{Key: over + "k"}); return err },
		"big request ID": func() error { _, err := server.Put(ctx, &api.PutRequest{Key: "k", RequestId: over}); return err },
		"big delete key": func() error { _, err := server.Delete(ctx, &api.DeleteRequest{Key: over + "k"}); return err },
	} {
		if err := call(); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s: error = %v, want InvalidArgument", name, err)
		}
	}
	if _, ok := store.Get("big"); ok {
		t.Fatal("oversized value was stored")
	}
	if _, err := server.Put(ctx, &api.PutRequest{Key: "max", Value: over[len("max"):]}); err != nil {
		t.Fatalf("Put at the limit failed: %v", err)
	}
}
