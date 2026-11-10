package transport

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Voters acknowledge immediately; learner acknowledgements can be withheld.
// This exercises the real Raft observation methods through the admin adapter.
type adminProgressTransport struct{ learnerReady atomic.Bool }

func (*adminProgressTransport) RequestVote(_ context.Context, _ string, req raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	return raft.RequestVoteResponse{Term: req.Term, VoteGranted: true}, nil
}

func (tr *adminProgressTransport) AppendEntries(ctx context.Context, address string, req raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	if address == "localhost:8004" && !tr.learnerReady.Load() {
		<-ctx.Done()
		return raft.AppendEntriesResponse{}, ctx.Err()
	}
	return raft.AppendEntriesResponse{Term: req.Term, Success: true}, nil
}

func (*adminProgressTransport) InstallSnapshot(_ context.Context, _ string, req raft.InstallSnapshotRequest) (raft.InstallSnapshotResponse, error) {
	return raft.InstallSnapshotResponse{Term: req.Term}, nil
}

func newAdminProgressServer(t *testing.T) (*AdminGRPCServer, *adminProgressTransport) {
	t.Helper()
	storage, err := raft.NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tr := &adminProgressTransport{}
	applyCh := make(chan raft.ApplyMsg, 16)
	appliedCh := make(chan raft.AppliedMsg, 16)
	node, err := raft.NewNodeWithRaftTransportPeers("node1", []raft.Peer{
		{ID: "node2", Address: "localhost:8002", Role: raft.MemberVoter},
		{ID: "node4", Address: "localhost:8004", Role: raft.MemberLearner},
	}, storage, tr, applyCh, appliedCh)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		node.Run(ctx)
	}()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-applyCh:
				select {
				case appliedCh <- raft.AppliedMsg{Index: msg.Index, Term: msg.Term}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	deadline := time.Now().Add(3 * time.Second)
	for node.State() != raft.StateLeader && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if node.State() != raft.StateLeader {
		t.Fatal("node did not become leader")
	}
	proposalCtx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	if _, err := node.Propose(proposalCtx, raft.Command{Type: raft.CommandPut, Key: "key", Value: "value"}); err != nil {
		t.Fatal(err)
	}
	return NewAdminGRPCServer(node), tr
}

func TestAdminWaitLearnerValidation(t *testing.T) {
	follower := NewAdminGRPCServer(newTestRaftNode(t, "node1", nil))
	for _, req := range []*api.WaitLearnerRequest{nil, {}, {Id: " "}} {
		if _, err := follower.WaitLearner(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("request=%v error=%v", req, err)
		}
	}
	if _, err := NewAdminGRPCServer(nil).WaitLearner(t.Context(), &api.WaitLearnerRequest{Id: "node4"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing node: %v", err)
	}
	if _, err := follower.WaitLearner(t.Context(), &api.WaitLearnerRequest{Id: "node4"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("follower: %v", err)
	}
	if _, err := follower.ListMembers(t.Context(), nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nil list request: %v", err)
	}
}

func TestAdminWaitLearnerFollowerRedirect(t *testing.T) {
	follower := newTestRaftNode(t, "follower", []string{"leader-node"})
	// Redirect endpoints are configured separately from replication peers.
	follower.SetLeaderAddresses(map[string]string{"leader-node": "leader"})
	follower.HandleAppendEntries(raft.AppendEntriesRequest{Term: 7, LeaderID: "leader-node"})
	client, err := NewClusterClient([]string{"follower"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	cacheTestAdmin(t, client, "follower", NewAdminGRPCServer(follower))
	cacheTestAdmin(t, client, "leader", &testAdminService{wait: func(_ context.Context, req *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
		return &api.WaitLearnerResponse{Id: req.GetId(), Term: 7, TargetIndex: 10, MatchIndex: 10}, nil
	}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	response, err := client.WaitLearner(ctx, "node4")
	if err != nil || response.GetId() != "node4" || response.GetTerm() != 7 || client.initialTarget() != "leader" {
		t.Fatalf("response=%v error=%v cached=%q", response, err, client.initialTarget())
	}
}

func TestAdminWaitLearnerErrors(t *testing.T) {
	server, _ := newAdminProgressServer(t)
	for _, test := range []struct {
		id   string
		code codes.Code
	}{
		{"bad id", codes.InvalidArgument},
		{"missing", codes.NotFound},
		{"node2", codes.FailedPrecondition},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err := server.WaitLearner(ctx, &api.WaitLearnerRequest{Id: test.id})
		cancel()
		if status.Code(err) != test.code {
			t.Fatalf("ID=%q error=%v, want %s", test.id, err, test.code)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := server.WaitLearner(ctx, &api.WaitLearnerRequest{Id: "node4"}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("timeout: %v", err)
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, err := server.WaitLearner(ctx, &api.WaitLearnerRequest{Id: "node4"}); status.Code(err) != codes.Canceled {
		t.Fatalf("canceled: %v", err)
	}
}

func TestAdminWaitLearnerReadyAndProgress(t *testing.T) {
	server, tr := newAdminProgressServer(t)
	tr.learnerReady.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	response, err := server.WaitLearner(ctx, &api.WaitLearnerRequest{Id: "node4"})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetId() != "node4" || response.GetTerm() == 0 || response.GetTargetIndex() == 0 || response.GetMatchIndex() < response.GetTargetIndex() {
		t.Fatalf("response=%v", response)
	}
	members, err := server.ListMembers(ctx, &api.ListMembersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !members.GetIsLeader() || members.GetSelfId() != "node1" || members.GetSelfRole() != "voter" || members.GetTerm() != response.GetTerm() || members.GetCommitIndex() != response.GetTargetIndex() {
		t.Fatalf("members=%v wait=%v", members, response)
	}
	found := false
	for _, member := range members.GetMembers() {
		if member.GetId() == "node4" {
			found = true
			if !member.GetProgressKnown() || !member.GetReady() || member.GetMatchIndex() < members.GetCommitIndex() || member.GetReplicationLag() != 0 {
				t.Fatalf("learner progress=%v", member)
			}
		}
	}
	if !found {
		t.Fatal("learner missing from membership")
	}
	server.node.HandleAppendEntries(raft.AppendEntriesRequest{Term: response.GetTerm() + 1, LeaderID: "node2"})
	members, err = server.ListMembers(ctx, &api.ListMembersRequest{})
	if err != nil || members.GetIsLeader() {
		t.Fatalf("follower members=%v error=%v", members, err)
	}
	if len(members.GetMembers()) != 2 {
		t.Fatalf("follower lost local membership: %v", members)
	}
	for _, member := range members.GetMembers() {
		if member.GetProgressKnown() || member.GetReady() {
			t.Fatalf("follower advertised progress: %v", member)
		}
	}
}

func TestAdminPromoteLearnerUsesJointConsensus(t *testing.T) {
	server, tr := newAdminProgressServer(t)
	tr.learnerReady.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	response, err := server.PromoteLearner(ctx, &api.PromoteLearnerRequest{Id: "node4"})
	if err != nil || !response.GetSuccess() {
		t.Fatalf("promotion response=%v error=%v", response, err)
	}
	membership, err := server.ListMembers(ctx, &api.ListMembersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if membership.GetSelfRole() != "voter" {
		t.Fatalf("self role after promotion = %s", membership.GetSelfRole())
	}
	for _, member := range membership.GetMembers() {
		if member.GetId() == "node4" && member.GetRole() != "voter" {
			t.Fatalf("promoted member role = %s", member.GetRole())
		}
	}
}

func TestAdminWaitLearnerLeadershipInterrupted(t *testing.T) {
	server, _ := newAdminProgressServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := server.WaitLearner(ctx, &api.WaitLearnerRequest{Id: "node4"})
		result <- err
	}()
	select {
	case err := <-result:
		t.Fatalf("wait finished before learner acknowledged: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	server.node.HandleAppendEntries(raft.AppendEntriesRequest{Term: server.node.CurrentTerm() + 1, LeaderID: "node2"})
	select {
	case err := <-result:
		if status.Code(err) != codes.Aborted {
			t.Fatalf("leadership interruption: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("wait did not observe leadership interruption")
	}
}
