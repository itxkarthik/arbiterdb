package raft

import (
	"context"
	"errors"
	"sync"
	"testing"
)

type voteTransportFunc func(
	ctx context.Context,
	peer string,
	request RequestVoteRequest,
) (RequestVoteResponse, error)

func (f voteTransportFunc) RequestVote(
	ctx context.Context,
	peer string,
	request RequestVoteRequest,
) (RequestVoteResponse, error) {
	// These tests exercise the real vote round, so every pre-vote passes.
	if request.PreVote {
		return RequestVoteResponse{Term: request.Term - 1, VoteGranted: true}, nil
	}
	return f(ctx, peer, request)
}

func TestMajorityFor(t *testing.T) {
	tests := []struct {
		clusterSize int
		want        int
	}{
		{clusterSize: 1, want: 1},
		{clusterSize: 2, want: 2},
		{clusterSize: 3, want: 2},
		{clusterSize: 4, want: 3},
		{clusterSize: 5, want: 3},
	}

	for _, test := range tests {
		got := majorityFor(test.clusterSize)

		if got != test.want {
			t.Fatalf(
				"cluster size %d: expected majority %d, got %d",
				test.clusterSize,
				test.want,
				got,
			)
		}
	}
}

func TestSingleNodeElectionBecomesLeader(t *testing.T) {
	node := newTestNode(t, "node1", nil)

	node.runElection(context.Background())

	if node.State() != StateLeader {
		t.Fatalf(
			"expected state %q, got %q",
			StateLeader,
			node.State(),
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected term 1, got %d",
			node.CurrentTerm(),
		)
	}

	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected vote for %q, got %q",
			"node1",
			node.VotedFor(),
		)
	}
}

func TestElectionBecomesLeaderWithMajority(t *testing.T) {
	transport := voteTransportFunc(
		func(
			ctx context.Context,
			peer string,
			request RequestVoteRequest,
		) (RequestVoteResponse, error) {
			switch peer {
			case "node2":
				return RequestVoteResponse{
					Term:        request.Term,
					VoteGranted: true,
				}, nil

			case "node3":
				return RequestVoteResponse{
					Term:        request.Term,
					VoteGranted: false,
				}, nil

			default:
				return RequestVoteResponse{}, errors.New(
					"unknown peer",
				)
			}
		},
	)

	node := newTestNodeWithVoteTransport(t,
		"node1",
		[]string{"node2", "node3"},
		transport,
	)

	node.runElection(context.Background())

	if node.State() != StateLeader {
		t.Fatalf(
			"expected state %q, got %q",
			StateLeader,
			node.State(),
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected term 1, got %d",
			node.CurrentTerm(),
		)
	}
}

func TestElectionRemainsCandidateWithoutMajority(
	t *testing.T,
) {
	transport := voteTransportFunc(
		func(
			ctx context.Context,
			peer string,
			request RequestVoteRequest,
		) (RequestVoteResponse, error) {
			return RequestVoteResponse{
				Term:        request.Term,
				VoteGranted: false,
			}, nil
		},
	)

	node := newTestNodeWithVoteTransport(t,
		"node1",
		[]string{"node2", "node3"},
		transport,
	)

	node.runElection(context.Background())

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state %q, got %q",
			StateCandidate,
			node.State(),
		)
	}

	if node.CurrentTerm() != 1 {
		t.Fatalf(
			"expected term 1, got %d",
			node.CurrentTerm(),
		)
	}

	if node.VotedFor() != "node1" {
		t.Fatalf(
			"expected self-vote for %q, got %q",
			"node1",
			node.VotedFor(),
		)
	}
}

func TestElectionIgnoresVoteRequestErrors(t *testing.T) {
	transport := voteTransportFunc(
		func(
			ctx context.Context,
			peer string,
			request RequestVoteRequest,
		) (RequestVoteResponse, error) {
			return RequestVoteResponse{},
				errors.New("peer unavailable")
		},
	)

	node := newTestNodeWithVoteTransport(t,
		"node1",
		[]string{"node2", "node3"},
		transport,
	)

	node.runElection(context.Background())

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state %q, got %q",
			StateCandidate,
			node.State(),
		)
	}
}

func TestElectionStepsDownOnHigherTermResponse(
	t *testing.T,
) {
	transport := voteTransportFunc(
		func(
			ctx context.Context,
			peer string,
			request RequestVoteRequest,
		) (RequestVoteResponse, error) {
			if peer == "node2" {
				return RequestVoteResponse{
					Term:        request.Term,
					VoteGranted: true,
				}, nil
			}

			return RequestVoteResponse{
				Term:        5,
				VoteGranted: false,
			}, nil
		},
	)

	node := newTestNodeWithVoteTransport(t,
		"node1",
		[]string{"node2", "node3"},
		transport,
	)

	node.runElection(context.Background())

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state %q, got %q",
			StateFollower,
			node.State(),
		)
	}

	if node.CurrentTerm() != 5 {
		t.Fatalf(
			"expected term 5, got %d",
			node.CurrentTerm(),
		)
	}

	if node.VotedFor() != "" {
		t.Fatalf(
			"expected vote to be cleared, got %q",
			node.VotedFor(),
		)
	}
}

func TestOldElectionResponseCannotElectNode(
	t *testing.T,
) {
	requestStarted := make(chan struct{})
	releaseResponse := make(chan struct{})

	var once sync.Once

	transport := voteTransportFunc(
		func(
			ctx context.Context,
			peer string,
			request RequestVoteRequest,
		) (RequestVoteResponse, error) {
			once.Do(func() {
				close(requestStarted)
			})

			select {
			case <-releaseResponse:
				return RequestVoteResponse{
					Term:        request.Term,
					VoteGranted: true,
				}, nil

			case <-ctx.Done():
				return RequestVoteResponse{}, ctx.Err()
			}
		},
	)

	node := newTestNodeWithVoteTransport(t,
		"node1",
		[]string{"node2"},
		transport,
	)

	done := make(chan struct{})

	go func() {
		defer close(done)
		node.runElection(context.Background())
	}()

	<-requestStarted

	// Begin another election before the old vote response arrives.
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	close(releaseResponse)
	<-done

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state %q, got %q",
			StateCandidate,
			node.State(),
		)
	}

	if node.CurrentTerm() != 2 {
		t.Fatalf(
			"expected current term 2, got %d",
			node.CurrentTerm(),
		)
	}
}

func TestElectionSendsCurrentLogMetadata(t *testing.T) {
	requests := make(chan RequestVoteRequest, 1)

	transport := voteTransportFunc(
		func(
			ctx context.Context,
			peer string,
			request RequestVoteRequest,
		) (RequestVoteResponse, error) {
			requests <- request

			return RequestVoteResponse{
				Term:        request.Term,
				VoteGranted: false,
			}, nil
		},
	)

	node := newTestNodeWithVoteTransport(t,
		"node1",
		[]string{"node2"},
		transport,
	)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if _, err := node.appendEntry(Command{
		Type:  CommandPut,
		Key:   "x",
		Value: "10",
	}); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeFollower(2); err != nil {
		t.Fatal(err)
	}

	node.runElection(context.Background())

	request := <-requests

	if request.Term != 3 {
		t.Fatalf(
			"expected request term 3, got %d",
			request.Term,
		)
	}

	if request.CandidateID != "node1" {
		t.Fatalf(
			"expected candidate ID %q, got %q",
			"node1",
			request.CandidateID,
		)
	}

	if request.LastLogIndex != 1 {
		t.Fatalf(
			"expected last log index 1, got %d",
			request.LastLogIndex,
		)
	}

	if request.LastLogTerm != 1 {
		t.Fatalf(
			"expected last log term 1, got %d",
			request.LastLogTerm,
		)
	}
}
