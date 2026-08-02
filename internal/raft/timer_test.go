package raft

import (
	"context"
	"testing"
	"time"
)

func TestRandomElectionTimeoutRange(t *testing.T) {
	for range 1000 {
		timeout := randomElectionTimeout()

		if timeout < minElectionTimeout {
			t.Fatalf(
				"timeout %v is below minimum %v",
				timeout,
				minElectionTimeout,
			)
		}

		if timeout >= maxElectionTimeout {
			t.Fatalf(
				"timeout %v exceeds maximum %v",
				timeout,
				maxElectionTimeout,
			)
		}
	}
}

func startTestElectionTimer(t *testing.T, node *Node) context.CancelFunc {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		node.runElectionTimer(ctx)
	}()

	t.Cleanup(func() {
		cancel()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("election timer did not stop")
		}
	})

	return cancel
}

func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if condition() {
			return
		}

		time.Sleep(5 * time.Millisecond)
	}

	t.Fatal("condition was not satisfied before timeout")
}

func TestElectionTimerStartsElection(t *testing.T) {
	node := newTestNodeWithElectionTimeout(t, 
		"node1",
		[]string{"node2", "node3"},
		func() time.Duration {
			return 20 * time.Millisecond
		},
	)

	startTestElectionTimer(t, node)

	waitForCondition(
		t,
		200*time.Millisecond,
		func() bool {
			return node.State() == StateCandidate
		},
	)

	if node.CurrentTerm() < 1 {
		t.Fatalf(
			"expected term to be at least 1, got %d",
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

func TestElectionTimerStartsAnotherElection(t *testing.T) {
	node := newTestNodeWithElectionTimeout(t, 
		"node1",
		[]string{"node2", "node3"},
		func() time.Duration {
			return 20 * time.Millisecond
		},
	)

	startTestElectionTimer(t, node)

	waitForCondition(
		t,
		300*time.Millisecond,
		func() bool {
			return node.CurrentTerm() >= 2
		},
	)

	if node.State() != StateCandidate {
		t.Fatalf(
			"expected state %q, got %q",
			StateCandidate,
			node.State(),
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

func TestResetElectionTimerDelaysElection(t *testing.T) {
	const timeout = 200 * time.Millisecond

	node := newTestNodeWithElectionTimeout(t, 
		"node1",
		[]string{"node2", "node3"},
		func() time.Duration {
			return timeout
		},
	)

	startTestElectionTimer(t, node)

	time.Sleep(100 * time.Millisecond)

	node.resetElectionTimer()

	// The original timer would already have expired after another
	// 100ms. Waiting 130ms proves that the reset delayed it.
	time.Sleep(130 * time.Millisecond)

	if node.State() != StateFollower {
		t.Fatalf(
			"expected state to remain %q after reset, got %q",
			StateFollower,
			node.State(),
		)
	}

	waitForCondition(
		t,
		200*time.Millisecond,
		func() bool {
			return node.State() == StateCandidate
		},
	)
}

func TestLeaderIgnoresElectionTimeout(t *testing.T) {
	node := newTestNodeWithElectionTimeout(t, 
		"node1",
		nil,
		func() time.Duration {
			return 20 * time.Millisecond
		},
	)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	termBefore := node.CurrentTerm()

	startTestElectionTimer(t, node)

	time.Sleep(100 * time.Millisecond)

	if node.State() != StateLeader {
		t.Fatalf(
			"expected state to remain %q, got %q",
			StateLeader,
			node.State(),
		)
	}

	if node.CurrentTerm() != termBefore {
		t.Fatalf(
			"expected term to remain %d, got %d",
			termBefore,
			node.CurrentTerm(),
		)
	}
}
