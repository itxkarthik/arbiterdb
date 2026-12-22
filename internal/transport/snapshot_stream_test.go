package transport

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/snapshot"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// snapshotFollower serves a follower whose gRPC server keeps the default 4 MiB
// message limit, so only a chunked transfer can deliver a large snapshot. It
// returns a client and the channel on which installed snapshots arrive.
func snapshotFollower(t *testing.T) (api.RaftServiceClient, *GRPCRaftTransport, <-chan raft.SnapshotApplyMsg, *snapshot.FileStore, *RaftGRPCServer) {
	t.Helper()
	follower := newTestRaftNode(t, "node2", []string{"node1", "node3"})
	store, err := snapshot.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	follower.SetSnapshotStore(store)
	applies := make(chan raft.SnapshotApplyMsg, 1)
	installed := make(chan raft.SnapshotApplyMsg, 1)
	follower.SetSnapshotApplyChannel(applies)
	go func() {
		for message := range applies {
			installed <- message
			message.Result <- nil
		}
	}()

	listener := bufconn.Listen(raftTestBufferSize)
	server := grpc.NewServer() // default 4 MiB receive limit
	raftServer := NewRaftGRPCServer(follower)
	api.RegisterRaftServiceServer(server, raftServer)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	dial := grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) })
	conn, err := grpc.NewClient("passthrough:///node2", dial, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	raftTransport := NewGRPCRaftTransport(dial, grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(func() { _ = raftTransport.Close() })
	return api.NewRaftServiceClient(conn), raftTransport, installed, store, raftServer
}

func streamContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A snapshot far over the 4 MiB message limit installs in chunks (#20).
func TestLargeSnapshotStreamsInChunks(t *testing.T) {
	_, raftTransport, installed, store, _ := snapshotFollower(t)
	data := bytes.Repeat([]byte("0123456789abcdef"), (50<<20)/16)

	response, err := raftTransport.InstallSnapshot(streamContext(t), "passthrough:///node2", raft.InstallSnapshotRequest{
		Term: 1, LeaderID: "node1", LastIncludedIndex: 7, LastIncludedTerm: 1, Data: data, Peers: []byte(`["node1","node3"]`),
	})
	if err != nil {
		t.Fatalf("50 MiB snapshot: %v", err)
	}
	if response.Term != 1 {
		t.Fatalf("response term = %d, want 1", response.Term)
	}
	select {
	case message := <-installed:
		if message.LastIncludedIndex != 7 || !bytes.Equal(message.Data, data) {
			t.Fatalf("installed index %d with %d bytes, want index 7 with %d", message.LastIncludedIndex, len(message.Data), len(data))
		}
	default:
		t.Fatal("snapshot was not handed to the state machine")
	}
	saved, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if string(saved.Peers) != `["node1","node3"]` {
		t.Fatalf("saved peer list = %q, want it carried through the stream", saved.Peers)
	}
}

// A stream is written to a spool file, not memory, and the file is removed
// whether the stream installs or fails; files left by a crash are removed at
// startup (#41).
func TestSnapshotStreamSpoolsToDiskAndCleansUp(t *testing.T) {
	client, raftTransport, installed, _, raftServer := snapshotFollower(t)
	dir := t.TempDir()
	stale := filepath.Join(dir, "incoming-1.snapshot.partial")
	if err := os.WriteFile(stale, []byte("left by a crash"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := raftServer.SetSnapshotSpoolDir(dir); err != nil {
		t.Fatal(err)
	}
	spoolFiles := func() []string {
		files, err := filepath.Glob(filepath.Join(dir, snapshotSpoolPattern))
		if err != nil {
			t.Fatal(err)
		}
		return files
	}
	if files := spoolFiles(); len(files) != 0 {
		t.Fatalf("stale spool files survived startup: %v", files)
	}

	stream, err := client.InstallSnapshotStream(streamContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&api.InstallSnapshotChunk{Term: 1, LeaderId: "node1", LastIncludedIndex: 7, LastIncludedTerm: 1, Data: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(spoolFiles()) != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if files := spoolFiles(); len(files) != 1 {
		t.Fatalf("spool files during a transfer = %v, want one", files)
	}
	if _, err := stream.CloseAndRecv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cut-off stream: error = %v, want InvalidArgument", err)
	}
	if files := spoolFiles(); len(files) != 0 {
		t.Fatalf("failed stream left spool files: %v", files)
	}

	data := bytes.Repeat([]byte("x"), 3*snapshotChunkBytes+5)
	if _, err := raftTransport.InstallSnapshot(streamContext(t), "passthrough:///node2", raft.InstallSnapshotRequest{
		Term: 1, LeaderID: "node1", LastIncludedIndex: 7, LastIncludedTerm: 1, Data: data,
	}); err != nil {
		t.Fatal(err)
	}
	if message := <-installed; !bytes.Equal(message.Data, data) {
		t.Fatalf("installed %d bytes, want %d", len(message.Data), len(data))
	}
	if files := spoolFiles(); len(files) != 0 {
		t.Fatalf("installed stream left spool files: %v", files)
	}
}

// The single-message fallback carries the peer list too (#21).
func TestUnarySnapshotCarriesPeers(t *testing.T) {
	client, _, _, store, _ := snapshotFollower(t)
	if _, err := client.InstallSnapshot(streamContext(t), &api.InstallSnapshotRequest{
		Term: 1, LeaderId: "node1", LastIncludedIndex: 7, LastIncludedTerm: 1, Data: []byte("state"), Peers: []byte(`["node1"]`),
	}); err != nil {
		t.Fatal(err)
	}
	saved, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if string(saved.Peers) != `["node1"]` {
		t.Fatalf("saved peer list = %q, want it carried by the unary call", saved.Peers)
	}
}

// A changed byte, a gap, or a stream cut off before its final chunk is
// rejected without installing anything, so the previous snapshot stays (#20).
func TestDamagedSnapshotStreamIsRejected(t *testing.T) {
	client, _, installed, _, _ := snapshotFollower(t)
	header := func(offset uint64, data string) *api.InstallSnapshotChunk {
		return &api.InstallSnapshotChunk{Term: 1, LeaderId: "node1", LastIncludedIndex: 7, LastIncludedTerm: 1, Offset: offset, Data: []byte(data)}
	}
	final := func(chunk *api.InstallSnapshotChunk, checksumOf string) *api.InstallSnapshotChunk {
		chunk.Done = true
		chunk.Checksum = snapshot.DataChecksum([]byte(checksumOf))
		return chunk
	}
	for _, test := range []struct {
		name   string
		chunks []*api.InstallSnapshotChunk
		want   codes.Code
	}{
		{"flipped byte", []*api.InstallSnapshotChunk{header(0, "abc"), final(header(3, "dXf"), "abcdef")}, codes.DataLoss},
		{"gap", []*api.InstallSnapshotChunk{header(0, "abc"), final(header(4, "ef"), "abcef")}, codes.InvalidArgument},
		{"cut off", []*api.InstallSnapshotChunk{header(0, "abc")}, codes.InvalidArgument},
	} {
		t.Run(test.name, func(t *testing.T) {
			stream, err := client.InstallSnapshotStream(streamContext(t))
			if err != nil {
				t.Fatal(err)
			}
			for _, chunk := range test.chunks {
				if err := stream.Send(chunk); err != nil {
					break
				}
			}
			if _, err := stream.CloseAndRecv(); status.Code(err) != test.want {
				t.Fatalf("error = %v, want %s", err, test.want)
			}
			select {
			case message := <-installed:
				t.Fatalf("damaged stream installed a snapshot at index %d", message.LastIncludedIndex)
			default:
			}
		})
	}
}

// Only one snapshot stream runs at a time, and a stream whose sender goes
// quiet is dropped, freeing the slot, so abandoned transfers cannot pile up
// buffers (#20).
func TestSnapshotStreamsAreLimitedAndExpire(t *testing.T) {
	previous := snapshotStreamIdleTimeout
	// Long enough that the first stream cannot go idle before the second is refused.
	snapshotStreamIdleTimeout = 2 * time.Second
	t.Cleanup(func() { snapshotStreamIdleTimeout = previous })
	client, _, _, _, server := snapshotFollower(t)
	chunk := &api.InstallSnapshotChunk{Term: 1, LeaderId: "node1", LastIncludedIndex: 7, LastIncludedTerm: 1, Data: []byte("abc")}

	abandoned, err := client.InstallSnapshotStream(streamContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := abandoned.Send(chunk); err != nil {
		t.Fatal(err)
	}
	// Wait until the server holds the slot for this stream.
	for deadline := time.Now().Add(5 * time.Second); len(server.snapshotSlot) == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the first stream never took the slot")
		}
	}

	second, err := client.InstallSnapshotStream(streamContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.CloseAndRecv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second concurrent stream: error = %v, want ResourceExhausted", err)
	}
	if _, err := abandoned.CloseAndRecv(); err == nil {
		t.Fatal("test setup: abandoned stream finished")
	}

	idle, err := client.InstallSnapshotStream(streamContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := idle.Send(chunk); err != nil {
		t.Fatal(err)
	}
	// Do not close: the server must give up on its own.
	recv := make(chan error, 1)
	go func() {
		_, err := idle.Header()
		if err == nil {
			err = idle.RecvMsg(new(api.InstallSnapshotResponse))
		}
		recv <- err
	}()
	select {
	case err := <-recv:
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("idle stream: error = %v, want DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server kept an idle snapshot stream open")
	}
}

// A sender that cancels mid-transfer frees the slot at once, so the leader's
// retry is not refused until the idle timeout (#20).
func TestCanceledSnapshotStreamReleasesSlot(t *testing.T) {
	client, _, _, _, server := snapshotFollower(t)
	chunk := &api.InstallSnapshotChunk{Term: 1, LeaderId: "node1", LastIncludedIndex: 7, LastIncludedTerm: 1, Data: []byte("abc")}
	waitForSlot := func(held bool) {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Second); (len(server.snapshotSlot) == 1) != held; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("slot held = %t, want %t (idle timeout is %s)", !held, held, snapshotStreamIdleTimeout)
			}
		}
	}
	for range 20 { // the lost-error path depends on a random select, so repeat
		ctx, cancel := context.WithCancel(t.Context())
		stream, err := client.InstallSnapshotStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(chunk); err != nil {
			t.Fatal(err)
		}
		waitForSlot(true)
		cancel()
		waitForSlot(false)
	}
}
