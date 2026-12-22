package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/snapshot"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// snapshotChunkBytes is the data carried by one InstallSnapshotChunk.
	snapshotChunkBytes = 1 << 20
	// maxStreamedSnapshotBytes bounds the spool file of one stream. The
	// in-memory state machine restores from the whole snapshot, so installing
	// reads the file back in one piece and the bound caps that read as well.
	maxStreamedSnapshotBytes int64 = 2 << 30
	// snapshotSpoolPattern names the file a stream is written to until it is
	// verified and installed.
	snapshotSpoolPattern = "incoming-*.snapshot.partial"
)

// SetSnapshotSpoolDir writes incoming snapshot streams to dir instead of the
// system temporary directory, and removes files left there by a crash.
func (s *RaftGRPCServer) SetSnapshotSpoolDir(dir string) error {
	stale, err := filepath.Glob(filepath.Join(dir, snapshotSpoolPattern))
	if err != nil {
		return err
	}
	for _, path := range stale {
		if err := os.Remove(path); err != nil {
			return fmt.Errorf("remove stale snapshot spool file: %w", err)
		}
	}
	s.spoolDir = dir
	return nil
}

// snapshotStreamIdleTimeout drops a stream whose sender stops sending, so an
// abandoned transfer frees its slot and spool file. A variable for tests.
var snapshotStreamIdleTimeout = 10 * time.Second

// streamSnapshot sends req in chunks. The final chunk carries the checksum and
// the membership data; the follower installs only after verifying it.
func streamSnapshot(ctx context.Context, client api.RaftServiceClient, req raft.InstallSnapshotRequest) (*api.InstallSnapshotResponse, error) {
	stream, err := client.InstallSnapshotStream(ctx)
	if err != nil {
		return nil, err
	}
	for offset := 0; ; {
		end := min(offset+snapshotChunkBytes, len(req.Data))
		chunk := &api.InstallSnapshotChunk{
			Term:              req.Term,
			LeaderId:          req.LeaderID,
			LastIncludedIndex: req.LastIncludedIndex,
			LastIncludedTerm:  req.LastIncludedTerm,
			Offset:            uint64(offset),
			Data:              req.Data[offset:end],
		}
		if end == len(req.Data) {
			chunk.Done = true
			chunk.Checksum = snapshot.DataChecksum(req.Data)
			chunk.LearnerRecords = req.LearnerRecords
			chunk.VoterConfiguration = req.VoterConfiguration
			chunk.Peers = req.Peers
		}
		// io.EOF means the server ended the stream; CloseAndRecv reports why.
		if err := stream.Send(chunk); err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		} else if err != nil || chunk.Done {
			break
		}
		offset = end
	}
	return stream.CloseAndRecv()
}

// InstallSnapshotStream writes a streamed snapshot to a spool file, rejecting
// gaps, changed headers and a checksum mismatch. Only a complete, verified
// snapshot reaches the install logic, so a broken stream leaves the previous
// snapshot in place; the spool file is removed however the stream ends.
func (s *RaftGRPCServer) InstallSnapshotStream(stream api.RaftService_InstallSnapshotStreamServer) error {
	if s.node == nil {
		return status.Error(codes.FailedPrecondition, "Raft is not configured")
	}
	select {
	case s.snapshotSlot <- struct{}{}:
		defer func() { <-s.snapshotSlot }()
	default:
		return status.Error(codes.ResourceExhausted, "another snapshot transfer is in progress")
	}

	// Recv cannot be interrupted, so it runs in its own goroutine; returning
	// from the handler ends the stream and that goroutine with it.
	type received struct {
		chunk *api.InstallSnapshotChunk
		err   error
	}
	chunks := make(chan received)
	go func() {
		for {
			chunk, err := stream.Recv()
			select {
			case chunks <- received{chunk, err}:
			case <-stream.Context().Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	idle := time.NewTimer(snapshotStreamIdleTimeout)
	defer idle.Stop()

	var first *api.InstallSnapshotChunk
	var spool *os.File
	var size int64
	defer func() {
		if spool != nil {
			_ = spool.Close()
			_ = os.Remove(spool.Name())
		}
	}()
	for {
		var next received
		select {
		case next = <-chunks:
		case <-idle.C:
			return status.Error(codes.DeadlineExceeded, "snapshot stream went idle")
		case <-stream.Context().Done():
			// The receive goroutine may exit on cancellation without passing
			// its error on; release the slot now, not at the idle timeout.
			return status.FromContextError(stream.Context().Err()).Err()
		}
		idle.Reset(snapshotStreamIdleTimeout)
		chunk, err := next.chunk, next.err
		if errors.Is(err, io.EOF) {
			return status.Error(codes.InvalidArgument, "snapshot stream ended before its final chunk")
		}
		if err != nil {
			return err
		}
		if first == nil {
			first = chunk
			if spool, err = os.CreateTemp(s.spoolDir, snapshotSpoolPattern); err != nil {
				return status.Errorf(codes.Internal, "create snapshot spool file: %v", err)
			}
		} else if chunk.GetTerm() != first.GetTerm() || chunk.GetLeaderId() != first.GetLeaderId() ||
			chunk.GetLastIncludedIndex() != first.GetLastIncludedIndex() || chunk.GetLastIncludedTerm() != first.GetLastIncludedTerm() {
			return status.Error(codes.InvalidArgument, "snapshot chunk header changed mid-stream")
		}
		if chunk.GetOffset() != uint64(size) {
			return status.Errorf(codes.InvalidArgument, "snapshot chunk at offset %d, expected %d", chunk.GetOffset(), size)
		}
		if size+int64(len(chunk.GetData())) > maxStreamedSnapshotBytes {
			return status.Errorf(codes.ResourceExhausted, "snapshot exceeds %d bytes", maxStreamedSnapshotBytes)
		}
		if _, err := spool.Write(chunk.GetData()); err != nil {
			return status.Errorf(codes.Internal, "write snapshot spool file: %v", err)
		}
		size += int64(len(chunk.GetData()))
		if !chunk.GetDone() {
			continue
		}
		// Verifying the bytes read back checks exactly what gets installed.
		data, err := os.ReadFile(spool.Name())
		if err != nil {
			return status.Errorf(codes.Internal, "read snapshot spool file: %v", err)
		}
		if snapshot.DataChecksum(data) != chunk.GetChecksum() {
			return status.Error(codes.DataLoss, "snapshot checksum mismatch")
		}
		response, err := s.node.HandleInstallSnapshot(stream.Context(), raft.InstallSnapshotRequest{
			Term:               first.GetTerm(),
			LeaderID:           first.GetLeaderId(),
			LastIncludedIndex:  first.GetLastIncludedIndex(),
			LastIncludedTerm:   first.GetLastIncludedTerm(),
			Data:               data,
			LearnerRecords:     chunk.GetLearnerRecords(),
			VoterConfiguration: chunk.GetVoterConfiguration(),
			Peers:              chunk.GetPeers(),
		})
		if err != nil {
			return status.Errorf(codes.Internal, "handle InstallSnapshot: %v", err)
		}
		return stream.SendAndClose(&api.InstallSnapshotResponse{Term: response.Term})
	}
}
