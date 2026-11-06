package raft

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func newLearnerProgressLeader(t *testing.T) *Node {
	t.Helper()
	n := newTestNode(t, "node1", []string{"node2", "node3", "learner"})
	n.peerRoles["learner"] = MemberLearner
	if _, err := n.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := n.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := n.appendEntry(Command{Type: CommandPut, Key: "x", Value: "v"}); err != nil {
			t.Fatal(err)
		}
	}
	n.commitIndex = 3
	return n
}

func learnerInView(t *testing.T, n *Node) MemberProgress {
	t.Helper()
	for _, peer := range n.MembershipProgress().Members {
		if peer.ID == "learner" {
			return peer
		}
	}
	t.Fatal("missing learner")
	return MemberProgress{}
}

func TestMembershipProgressRequiresCurrentTermAcknowledgement(t *testing.T) {
	n := newLearnerProgressLeader(t)
	if p := learnerInView(t, n); p.ProgressKnown || p.Ready {
		t.Fatalf("unacknowledged learner = %+v", p)
	}
	n.processAppendEntriesResponse("learner", n.CurrentTerm(), AppendEntriesRequest{PrevLogIndex: 2}, AppendEntriesResponse{Term: n.CurrentTerm(), Success: true})
	if p := learnerInView(t, n); !p.ProgressKnown || p.MatchIndex != 2 || p.ReplicationLag != 1 || p.Ready {
		t.Fatalf("lagging learner = %+v", p)
	}
	n.processAppendEntriesResponse("learner", n.CurrentTerm(), AppendEntriesRequest{PrevLogIndex: 5}, AppendEntriesResponse{Term: n.CurrentTerm(), Success: true})
	if p := learnerInView(t, n); !p.Ready || p.ReplicationLag != 0 {
		t.Fatalf("caught-up learner = %+v", p)
	}
	if n.CommitIndex() != 3 {
		t.Fatal("learner advanced commit index")
	}
	if err := n.becomeFollower(2); err != nil {
		t.Fatal(err)
	}
	if p := learnerInView(t, n); p.ProgressKnown || p.Ready || p.MatchIndex != 0 {
		t.Fatalf("follower exposed progress = %+v", p)
	}
	if _, err := n.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := n.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	if p := learnerInView(t, n); p.ProgressKnown || p.Ready {
		t.Fatalf("new term reused acknowledgement = %+v", p)
	}
}

func TestWaitLearnerUsesFixedTargetAndWakesOnLearnerAcknowledgement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLearnerProgressLeader(t)
		type outcome struct {
			result LearnerCatchUp
			err    error
		}
		done := make(chan outcome, 1)
		go func() { result, err := n.WaitLearner(context.Background(), "learner"); done <- outcome{result, err} }()
		synctest.Wait()
		select {
		case result := <-done:
			t.Fatalf("wait returned before acknowledgement: %+v", result)
		default:
		}
		n.mu.Lock()
		n.commitIndex = 5
		n.mu.Unlock()
		n.processAppendEntriesResponse("learner", n.CurrentTerm(), AppendEntriesRequest{PrevLogIndex: 3}, AppendEntriesResponse{Term: n.CurrentTerm(), Success: true})
		synctest.Wait()
		got := <-done
		if got.err != nil || got.result.TargetIndex != 3 || got.result.MatchIndex != 3 {
			t.Fatalf("wait result = %+v error=%v", got.result, got.err)
		}
		if p := learnerInView(t, n); p.Ready || p.ReplicationLag != 2 {
			t.Fatalf("fixed target confused with current readiness: %+v", p)
		}
	})
}

func TestWaitLearnerSnapshotAcknowledgementWakesWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLearnerProgressLeader(t)
		done := make(chan error, 1)
		go func() { _, err := n.WaitLearner(context.Background(), "learner"); done <- err }()
		synctest.Wait()
		n.processInstallSnapshotResponse("learner", n.CurrentTerm(), 3, InstallSnapshotResponse{Term: n.CurrentTerm()})
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestWaitLearnerAbortsOnLeadershipChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLearnerProgressLeader(t)
		done := make(chan error, 1)
		go func() { _, err := n.WaitLearner(context.Background(), "learner"); done <- err }()
		synctest.Wait()
		if err := n.becomeFollower(n.CurrentTerm() + 1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := <-done; !errors.Is(err, ErrLeadershipLost) {
			t.Fatalf("error = %v", err)
		}
	})
}

func TestWaitLearnerBoundedAndCancelable(t *testing.T) {
	for _, test := range []struct {
		name    string
		timeout time.Duration
	}{{"caller deadline", time.Second}, {"server cap", time.Hour}} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newLearnerProgressLeader(t)
				ctx, cancel := context.WithTimeout(context.Background(), test.timeout)
				defer cancel()
				started := time.Now()
				_, err := n.WaitLearner(ctx, "learner")
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("error = %v", err)
				}
				if elapsed := time.Since(started); elapsed != min(test.timeout, learnerWaitTimeout) {
					t.Fatalf("elapsed = %s", elapsed)
				}
			})
		})
	}
	n := newLearnerProgressLeader(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := n.WaitLearner(ctx, "learner"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled wait = %v", err)
	}
}

func TestWaitLearnerValidatesMemberAndLeader(t *testing.T) {
	n := newLearnerProgressLeader(t)
	for _, test := range []struct {
		id   string
		want error
	}{{"", ErrInvalidMember}, {"bad id", ErrInvalidMember}, {"missing", ErrMemberNotFound}, {"node1", ErrNotLearner}, {"node2", ErrNotLearner}} {
		if _, err := n.WaitLearner(t.Context(), test.id); !errors.Is(err, test.want) {
			t.Fatalf("id=%q error=%v want=%v", test.id, err, test.want)
		}
	}
	if err := n.becomeFollower(2); err != nil {
		t.Fatal(err)
	}
	if _, err := n.WaitLearner(t.Context(), "learner"); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower wait = %v", err)
	}
}

func TestWaitLearnerEmptyLogStillRequiresAcknowledgement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newLearnerProgressLeader(t)
		n.mu.Lock()
		n.log = nil
		n.commitIndex = 0
		n.mu.Unlock()
		done := make(chan error, 1)
		go func() { _, err := n.WaitLearner(context.Background(), "learner"); done <- err }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("unacknowledged zero target returned %v", err)
		default:
		}
		n.processAppendEntriesResponse("learner", n.CurrentTerm(), AppendEntriesRequest{}, AppendEntriesResponse{Term: n.CurrentTerm(), Success: true})
		synctest.Wait()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestStaleReplicationResponsesCannotReadyLearner(t *testing.T) {
	n := newLearnerProgressLeader(t)
	term := n.CurrentTerm()
	if err := n.becomeFollower(term + 1); err != nil {
		t.Fatal(err)
	}
	if _, err := n.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := n.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	n.processAppendEntriesResponse("learner", term, AppendEntriesRequest{PrevLogIndex: 5}, AppendEntriesResponse{Term: term, Success: true})
	n.processInstallSnapshotResponse("learner", term, 5, InstallSnapshotResponse{Term: term})
	if p := learnerInView(t, n); p.ProgressKnown || p.Ready {
		t.Fatalf("stale response set progress: %+v", p)
	}
}
