package transport

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const raftTestBufferSize = 1024 * 1024

func TestRaftLogEntryCodecPreservesNoop(t *testing.T) {
	want := raft.LogEntry{Index: 7, Term: 3, Command: raft.Command{Type: raft.CommandNoop}}
	got, err := protoLogEntryToRaft(raftLogEntryToProto(want))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("round-trip no-op = %+v, want %+v", got, want)
	}
}

func TestGRPCRaftTransportRequestVote(t *testing.T) {
	listener := bufconn.Listen(raftTestBufferSize)

	follower := newTestRaftNode(t, "node2", []string{"node1", "node3"})

	grpcServer := grpc.NewServer()

	api.RegisterRaftServiceServer(
		grpcServer,
		NewRaftGRPCServer(follower),
	)

	serverDone := make(chan struct{})

	go func() {
		defer close(serverDone)

		if err := grpcServer.Serve(listener); err != nil {
			return
		}
	}()

	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
		<-serverDone
	})

	dialer := func(
		ctx context.Context,
		address string,
	) (net.Conn, error) {
		return listener.DialContext(ctx)
	}

	voteTransport := NewGRPCRaftTransport(
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)

	t.Cleanup(func() {
		if err := voteTransport.Close(); err != nil {
			t.Errorf(
				"failed to close vote transport: %v",
				err,
			)
		}
	})

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	response, err := voteTransport.RequestVote(
		ctx,
		"passthrough:///raft-test",
		raft.RequestVoteRequest{
			Term:         1,
			CandidateID:  "node1",
			LastLogIndex: 0,
			LastLogTerm:  0,
		},
	)
	if err != nil {
		t.Fatalf("RequestVote failed: %v", err)
	}

	if !response.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	if response.Term != 1 {
		t.Fatalf(
			"expected response term 1, got %d",
			response.Term,
		)
	}

	if follower.CurrentTerm() != 1 {
		t.Fatalf(
			"expected follower term 1, got %d",
			follower.CurrentTerm(),
		)
	}

	if follower.VotedFor() != "node1" {
		t.Fatalf(
			"expected follower to vote for %q, got %q",
			"node1",
			follower.VotedFor(),
		)
	}
}

func TestGRPCRaftTransportRejectsSecondCandidate(
	t *testing.T,
) {
	listener := bufconn.Listen(raftTestBufferSize)
	follower := newTestRaftNode(t, "node2", []string{"node1", "node3"})

	grpcServer := grpc.NewServer()

	api.RegisterRaftServiceServer(
		grpcServer,
		NewRaftGRPCServer(follower),
	)

	go func() {
		_ = grpcServer.Serve(listener)
	}()

	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})

	dialer := func(
		ctx context.Context,
		address string,
	) (net.Conn, error) {
		return listener.DialContext(ctx)
	}

	voteTransport := NewGRPCRaftTransport(
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)
	t.Cleanup(func() {
		_ = voteTransport.Close()
	})

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	firstResponse, err := voteTransport.RequestVote(
		ctx,
		"passthrough:///raft-test",
		raft.RequestVoteRequest{
			Term:        1,
			CandidateID: "node1",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if !firstResponse.VoteGranted {
		t.Fatal("expected first vote to be granted")
	}

	secondResponse, err := voteTransport.RequestVote(
		ctx,
		"passthrough:///raft-test",
		raft.RequestVoteRequest{
			Term:        1,
			CandidateID: "node3",
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if secondResponse.VoteGranted {
		t.Fatal(
			"expected second candidate in same term to be rejected",
		)
	}

	if follower.VotedFor() != "node1" {
		t.Fatalf(
			"expected existing vote for %q, got %q",
			"node1",
			follower.VotedFor(),
		)
	}
}

func TestRaftGRPCServerRejectsNilRequest(t *testing.T) {
	server := NewRaftGRPCServer(
		newTestRaftNode(t, "node1", nil),
	)

	_, err := server.RequestVote(
		context.Background(),
		nil,
	)
	if err == nil {
		t.Fatal("expected nil request error")
	}

	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf(
			"expected code %q, got %q",
			codes.InvalidArgument,
			status.Code(err),
		)
	}
}

// Raft RPCs larger than gRPC's 4 MiB default must get through (#10).
func TestGRPCRaftTransportCarriesMessagesLargerThanDefaultLimit(t *testing.T) {
	listener := bufconn.Listen(raftTestBufferSize)
	follower := newTestRaftNode(t, "node2", []string{"node1", "node3"})
	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(MaxRaftMessageBytes))
	api.RegisterRaftServiceServer(grpcServer, NewRaftGRPCServer(follower))
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	raftTransport := NewGRPCRaftTransport(
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	t.Cleanup(func() { _ = raftTransport.Close() })

	big := strings.Repeat("v", 6<<20)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	response, err := raftTransport.AppendEntries(ctx, "passthrough:///node2", raft.AppendEntriesRequest{
		Term: 1, LeaderID: "node1",
		Entries: []raft.LogEntry{{Index: 1, Term: 1, Command: raft.Command{Type: raft.CommandPut, Key: "k", Value: big}}},
	})
	if err != nil {
		t.Fatalf("6 MiB AppendEntries failed: %v", err)
	}
	if !response.Success {
		t.Fatalf("follower rejected the entry: %+v", response)
	}
}
