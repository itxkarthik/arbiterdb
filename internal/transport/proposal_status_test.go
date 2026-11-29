package transport

import (
	"context"
	"fmt"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A step-down while a write waits must surface as the retryable not-leader
// status, not codes.Internal (issue #7).
func TestRaftProposalStatusMapsStepDownToFailedPrecondition(t *testing.T) {
	stepDown := &raft.NotLeaderError{LeaderID: "node2", LeaderAddress: "localhost:8081"}
	for _, err := range []error{stepDown, fmt.Errorf("propose: %w", stepDown)} {
		got := raftProposalStatus(context.Background(), err)
		if code := status.Code(got); code != codes.FailedPrecondition {
			t.Fatalf("raftProposalStatus(%v) code = %s, want FailedPrecondition", err, code)
		}
		if !retryable(got) {
			t.Fatalf("status %v is not retryable by ClusterClient", got)
		}
	}
}
