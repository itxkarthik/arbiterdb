package transport

import (
	"context"
	"errors"
	"io"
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
	// maxStreamedSnapshotBytes bounds what a follower buffers for one stream.
	// shortcut: the follower assembles the snapshot in memory, as the restore
	// path needs it whole anyway; spill to a .partial file if snapshots outgrow RAM.
	maxStreamedSnapshotBytes int64 = 2 << 30
)

// snapshotStreamIdleTimeout drops a stream whose sender stops sending, so an
// abandoned transfer frees its slot and buffer. A variable for tests.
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

// InstallSnapshotStream assembles a streamed snapshot, rejecting gaps, changed
// headers and a checksum mismatch. Only a complete, verified snapshot reaches
// the install logic, so a broken stream leaves the previous snapshot in place.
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
	var data []byte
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
		} else if chunk.GetTerm() != first.GetTerm() || chunk.GetLeaderId() != first.GetLeaderId() ||
			chunk.GetLastIncludedIndex() != first.GetLastIncludedIndex() || chunk.GetLastIncludedTerm() != first.GetLastIncludedTerm() {
			return status.Error(codes.InvalidArgument, "snapshot chunk header changed mid-stream")
		}
		if chunk.GetOffset() != uint64(len(data)) {
			return status.Errorf(codes.InvalidArgument, "snapshot chunk at offset %d, expected %d", chunk.GetOffset(), len(data))
		}
		if int64(len(data))+int64(len(chunk.GetData())) > maxStreamedSnapshotBytes {
			return status.Errorf(codes.ResourceExhausted, "snapshot exceeds %d bytes", maxStreamedSnapshotBytes)
		}
		data = append(data, chunk.GetData()...)
		if !chunk.GetDone() {
			continue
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
