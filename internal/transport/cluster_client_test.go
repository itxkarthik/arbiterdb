package transport

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestLeaderHint(t *testing.T) {
	notLeader := status.Error(codes.FailedPrecondition, "not leader")

	tests := []struct {
		name       string
		err        error
		headers    metadata.MD
		wantLeader string
		wantHint   bool
	}{
		{
			name:     "non failed precondition",
			err:      status.Error(codes.Unavailable, "unavailable"),
			headers:  metadata.Pairs("arbiterdb-error", "not-leader"),
			wantHint: false,
		},
		{
			name:     "missing error kind",
			err:      notLeader,
			headers:  metadata.MD{},
			wantHint: false,
		},
		{
			name:     "other error kind",
			err:      notLeader,
			headers:  metadata.Pairs("arbiterdb-error", "invalid-request"),
			wantHint: false,
		},
		{
			name:     "leader unknown",
			err:      notLeader,
			headers:  metadata.Pairs("arbiterdb-error", "not-leader"),
			wantHint: true,
		},
		{
			name: "leader address",
			err:  notLeader,
			headers: metadata.Pairs(
				"arbiterdb-error", "not-leader",
				"arbiterdb-leader-address", "node-2:9000",
			),
			wantLeader: "node-2:9000",
			wantHint:   true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			leader, hinted := leaderHint(test.err, test.headers)
			if leader != test.wantLeader || hinted != test.wantHint {
				t.Fatalf("leaderHint() = (%q, %t), want (%q, %t)", leader, hinted, test.wantLeader, test.wantHint)
			}
		})
	}
}

func TestRetryHelpers(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		retryable bool
	}{
		{name: "unavailable", err: status.Error(codes.Unavailable, "unavailable"), retryable: true},
		{name: "failed precondition without not-leader header", err: status.Error(codes.FailedPrecondition, "not a learner"), retryable: false},
		{name: "invalid argument", err: status.Error(codes.InvalidArgument, "invalid"), retryable: false},
		{name: "plain error", err: assertError{}, retryable: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := retryable(test.err); got != test.retryable {
				t.Fatalf("retryable() = %t, want %t", got, test.retryable)
			}
		})
	}

	for attempt, want := range map[int]time.Duration{
		0: 50 * time.Millisecond,
		1: 100 * time.Millisecond,
		5: 300 * time.Millisecond,
	} {
		if got := retryDelay(attempt); got != want {
			t.Fatalf("retryDelay(%d) = %s, want %s", attempt, got, want)
		}
	}
}

type assertError struct{}

func (assertError) Error() string { return "plain error" }
